// Package gate 为服务接入 WebSocket、消息路由和下行委托。逻辑会话由接入服务管理。
package gate

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/ngnl47/tx/component"
	core "github.com/ngnl47/tx/internal/cluster"
	native "github.com/ngnl47/tx/internal/cluster/gate"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/rpc"
)

type (
	BatchPushRequest    = native.BatchPushRequest
	BatchPushResult     = native.BatchPushResult
	BatchRecipient      = native.BatchRecipient
	SubscriptionRequest = native.SubscriptionRequest
)

const (
	BatchMulticast = native.BatchMulticast
	BatchBroadcast = native.BatchBroadcast
	BatchPublish   = native.BatchPublish
)

var ErrWriteTimeout = network.ErrWriteTimeout

// ErrNotFoundSession 仅在目标会话不存在且本次零接纳时由 Push 委托原样返回。
// UID 确认单播可据此重查位置。部分接纳或结果未知时不得使用。
var ErrNotFoundSession = transport.ErrNotFoundSession

// Conn 始终指向原物理接入。发送成功后正文不可改写；Shutdown 发起关闭，不等待自己的回调。
type Conn interface {
	ID() int64
	Send(route, seq int32, body []byte) error
	Shutdown(force bool)
}

type conn struct {
	raw *network.Conn
}

func (c conn) ID() int64           { return c.raw.ID() }
func (c conn) Shutdown(force bool) { c.raw.Shutdown(force) }

func (c conn) Send(route, seq int32, body []byte) error {
	return c.raw.SendMessage(route, seq, buffer.Wrap(body))
}

// Hooks 仅在回调期间借用切片。Filter 返回 true 才将合法上行交给路由。
// Push 在查找物理连接之前执行；返回已处理或错误时不继续向物理连接发送。
type Hooks struct {
	Connect      func(Conn)
	Filter       func(cid int64, route, seq int32, body []byte, err error) bool
	Disconnect   func(cid int64)
	Push         func(context.Context, cluster.Session, int64, bool, []byte) (bool, error)
	BatchPush    func(context.Context, BatchPushRequest, []BatchRecipient, []byte) (BatchPushResult, error)
	Subscription func(context.Context, SubscriptionRequest) ([]int64, error)
	Failure      func(string)
}

type Options struct {
	ID, Listen     string
	CheckOrigin    func(*http.Request) bool
	MaxConnections int
	OneWay         *cluster.OneWay
	Locator        *cluster.Locations
	// RPC 借用本实例的 Unary 登记入口。独立接入不提供确认命令时可以省略。
	RPC   rpc.Registrar
	Hooks Hooks
}

// Gate 拥有本次接入监听和集群连接，借用集群资源直至关闭且所有 SID 绑定已释放。
type Gate struct {
	gate   *native.Gate
	server *network.Server
}

func New(o Options) (*Gate, error) {
	if o.OneWay == nil || o.Locator == nil || o.ID == "" || o.Listen == "" || o.MaxConnections < 0 {
		return nil, transport.ErrInvalidArgument
	}
	addr, err := o.OneWay.GateAddress()
	if err != nil {
		return nil, err
	}
	codec := core.Codec(o.OneWay)
	server := &network.Server{
		Protocol: network.WS, Address: o.Listen, CheckOrigin: o.CheckOrigin, MaxConnections: o.MaxConnections,
		Options: network.Options{Codec: codec, WriteTimeout: 5 * time.Second, CloseTimeout: 5 * time.Second},
	}
	h := o.Hooks
	hooks := native.Hooks{Push: h.Push, BatchPush: h.BatchPush, Subscription: h.Subscription, Failure: h.Failure}
	if h.Connect != nil {
		hooks.Connect = func(c *network.Conn) { h.Connect(conn{c}) }
	}
	if h.Filter != nil {
		hooks.Filter = func(c *network.Conn, route, seq int32, data []byte, err error) bool {
			return h.Filter(c.ID(), route, seq, data, err)
		}
	}
	if h.Disconnect != nil {
		hooks.Disconnect = func(c *network.Conn) { h.Disconnect(c.ID()) }
	}
	g := native.New(native.Options{
		ID: o.ID, Address: addr, Server: server, Connections: core.ConnectionsPerTarget(o.OneWay), Hooks: hooks,
		OneWay: core.OneWay(o.OneWay), Members: core.Members(o.OneWay), Locator: core.Locator(o.Locator),
	})
	if o.RPC != nil {
		if err := o.RPC.Register(g.RegisterCommands); err != nil {
			return nil, err
		}
	}
	return &Gate{gate: g, server: server}, nil
}

func (g *Gate) Start(ctx context.Context) error { return g.gate.Start(ctx) }
func (g *Gate) Addr() string                    { return g.server.Addr() }

// Close 使用 Gate 自身的登记超时关闭接入。
func (g *Gate) Close() error {
	return g.Shutdown(context.Background())
}

// Shutdown 将登记操作限制在宿主的剩余期限内，仍等待物理接入实际退出。
// 返回 component.ErrStopDeferred 时需保留成员句柄，后续调用只续做未完成的注销。
func (g *Gate) Shutdown(ctx context.Context) error {
	err := g.gate.Shutdown(ctx)
	if errors.Is(err, native.ErrDeregistrationPending) {
		return errors.Join(component.ErrStopDeferred, err)
	}
	return err
}

func (g *Gate) ConnectionCount() int64 { return g.gate.ConnectionCount() }

// HasNode 表示本 Gate 当前可见该节点，不保证节点接纳后续业务。
func (g *Gate) HasNode(id string) bool { return g.gate.HasNode(id) }

// RetainUserBinding 在首次绑定前保留逻辑资格。短断期间保留归属，SID 结束时由调用者释放。
func (g *Gate) RetainUserBinding(uid int64) (func(context.Context) error, error) {
	return g.gate.RetainUserBinding(uid)
}
