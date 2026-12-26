// Package node 负责服务实例的单向通信和实体承载登记。
// 来源为 Due cluster/node，许可见 tx/third_party/due/LICENSE。
package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/modules/rpc"
)

var (
	ErrNodeShutdown     = actorruntime.ErrNodeShutdown
	ErrIllegalOperation = actorruntime.ErrIllegalOperation
)

// Options 由服务装配方提供。Members 和 Locator 由所属实例借出。
// Codec 只处理通信包头，正文由应用的 Unmarshal 解码。
type Options struct {
	ID, Name string
	Address  string
	OneWay   *link.OneWay
	Members  *membership.Handle
	Locator  *locator.Locator
	// RPCClient 借自所属实例，供 Gate 确认命令使用。仅单向投递时可省略。
	RPCClient   rpc.Client
	Codec       *packet.Codec
	Connections int
	Unmarshal   func([]byte, any) error
	Failure     func(string)
	PostRoute   actorruntime.RouteHandler
	// BindContext 使用接收方能力，独立运行的内核可不装配。
	BindContext func(context.Context) context.Context
}

// Node 管理 Actor 单向接收入口及端点登记，执行与排水复用所属实例的 ActorRuntime。
type Node struct {
	*actorruntime.Engine
	*actorruntime.Router
	opts     Options
	nodes    *link.Nodes
	gates    *link.Gates
	listener *oneway.Server
	member   membership.Member

	life        sync.Mutex
	prepared    atomic.Bool
	published   atomic.Bool
	closeErr    error
	destroyOnce sync.Once
	destroyErr  error
}

// New 供单独运行通信内核的调用方使用，服务宿主通过 Attach 交付已装配的执行内核。
func New(opts Options) *Node {
	return Attach(opts, actorruntime.New(actorruntime.Options{ID: opts.ID, Name: opts.Name, BindContext: opts.BindContext, Unmarshal: opts.Unmarshal}))
}

// Attach 借用所属实例的身份和内核，通信资源随 Node 释放。
func Attach(opts Options, engine *actorruntime.Engine) *Node {
	runtime := engine.View()
	opts.ID, opts.Name = runtime.ID(), runtime.Name()
	n := &Node{opts: opts, Engine: engine}
	n.Router = engine.Attach(n.reply, opts.PostRoute)
	return n
}

// State 将本地执行状态投影到现行成员登记，不用发现状态作为本地准入依据。
func (n *Node) State() membership.State {
	// 本地方法先于通信开放。准备失败时，排水钩子也只能看到未就绪的通信入口。
	if !n.prepared.Load() {
		return membership.Shut
	}
	switch n.Engine.State() {
	case actorruntime.Work:
		return membership.Work
	case actorruntime.Busy:
		return membership.Busy
	case actorruntime.Hang:
		return membership.Hang
	default:
		return membership.Shut
	}
}

// Quiesce 供独立运行的宿主先封闭本地准入，再通知发现目录停止分配。
func (n *Node) Quiesce() error {
	n.life.Lock()
	defer n.life.Unlock()
	n.Engine.Quiesce()
	return n.hangLocked()
}

// Hang 只更新成功公布过的成员，保留错误供宿主统一报告。
func (n *Node) Hang() error {
	n.life.Lock()
	defer n.life.Unlock()
	return n.hangLocked()
}

func (n *Node) hangLocked() error {
	if n.published.Load() && n.member.State != membership.Hang.String() {
		n.closeErr = n.publish(context.Background(), membership.Hang)
	}
	return n.closeErr
}

// Close 等待 Actor、在途绑定申请、关闭钩子与已接纳的 Task 退出，不等待存量归属解除。
func (n *Node) Close() error {
	err := n.Quiesce()
	<-n.Done()
	return err
}

// Destroy 由宿主在最终写回后调用。启动回滚也走同一条等待路径，不代替正常退出确认。
func (n *Node) Destroy() error {
	n.destroyOnce.Do(func() {
		n.destroyErr = errors.Join(n.Close(), n.CloseCommunication())
	})
	return n.destroyErr
}

// HangError 在写回延期时读取已完成的登记结果，销毁后由宿主保存完整的关闭结果。
func (n *Node) HangError() error {
	n.life.Lock()
	defer n.life.Unlock()
	return n.closeErr
}
