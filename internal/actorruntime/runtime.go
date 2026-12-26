// Package actorruntime 管理一个服务实例的静态方法、单邮箱和执行退出。
// 来源为 Due cluster/node，许可见 tx/third_party/due/LICENSE。
package actorruntime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/transport"
)

var (
	ErrNodeShutdown     = errors.New("node: shutdown")
	ErrNodeBusy         = errors.New("node: busy")
	ErrActorExists      = errors.New("node: actor kind already registered")
	ErrActorNotStarted  = errors.New("node: actor stopped")
	ErrNotFoundActor    = errors.New("node: actor not found")
	ErrNotBindActor     = errors.New("node: actor not bound")
	ErrActorMailboxFull = errors.New("node: actor mailbox full")
	ErrActorPanicked    = errors.New("node: actor panicked")
	ErrIllegalOperation = errors.New("node: illegal operation")
	ErrInvalidRoutes    = errors.New("node: invalid routes")
	ErrUnregisterRoute  = errors.New("node: route not registered")
)

// Options 来自所属服务实例。独立内核可以省略授权绑定和正文解码。
type Options struct {
	ID, Name    string
	BindContext func(context.Context) context.Context
	Unmarshal   func([]byte, any) error
}

// State 只描述本地执行资格，通信入口自行决定何时公布。
type State uint32

const (
	Shut State = iota
	Work
	Busy
	Hang
)

// Engine 是装配方持有的执行所有者。没有单向入口时不创建路由表或分派队列。
type Engine struct {
	opts    Options
	kinds   map[string]*ActorKind
	hooks   []func()
	inbound context.Context
	pool    sync.Pool
	router  *Router

	life    sync.Mutex
	sealed  bool
	state   atomic.Uint32
	waitMu  sync.Mutex
	pending int
	done    chan struct{}
}

func New(opts Options) *Engine {
	n := &Engine{opts: opts, kinds: make(map[string]*ActorKind), done: make(chan struct{})}
	n.inbound = n.bindContext(context.Background())
	n.pool.New = func() any { return &request{runtime: n} }
	return n
}

// Inbound 为无父调用的入口提供目标实例上下文。
func (n *Engine) Inbound() context.Context { return n.inbound }

// Open 在所有服务完成 Init 后冻结方法表，才允许业务启动时冷建。
func (n *Engine) Open(ctx context.Context) error {
	n.life.Lock()
	defer n.life.Unlock()
	if !n.configuring() {
		return ErrIllegalOperation
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n.sealed = true
	n.state.Store(uint32(Work))
	return nil
}

// SetBusy 只调整新增准入，不能在停止期间重新开放。
func (n *Engine) SetBusy(busy bool) error {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	if err := n.checkAdmission(true); err != nil {
		return err
	}
	next := Work
	if busy {
		next = Busy
	}
	n.state.Store(uint32(next))
	return nil
}

func (n *Engine) bindContext(ctx context.Context) context.Context {
	if n.opts.BindContext != nil {
		return n.opts.BindContext(ctx)
	}
	return ctx
}

func (n *Engine) State() State      { return State(n.state.Load()) }
func (n *Engine) configuring() bool { return !n.sealed && n.State() == Shut }

// OnClose 的回调可登记收尾任务，不能同步等待所属执行入口退出。
func (n *Engine) OnClose(fn func()) error {
	if !n.configuring() || fn == nil {
		return ErrIllegalOperation
	}
	n.hooks = append(n.hooks, fn)
	return nil
}

// checkAdmission 统一判断本地访问和新增资格。Busy 仅可复用已有实例。
func (n *Engine) checkAdmission(existing bool) error {
	switch n.State() {
	case Work:
		return nil
	case Busy:
		if existing {
			return nil
		}
		return ErrNodeBusy
	default:
		return ErrNodeShutdown
	}
}

// AdmitNewWork 让冷建和绑定申请与 Hang 互斥登记。只在登记时持锁，
// Actor 退出或绑定操作完成后由各自的持有方归还计数。
func (n *Engine) AdmitNewWork(ctx context.Context) error {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.checkAdmission(false); err != nil {
		return err
	}
	n.pending++
	return nil
}

// FinishWork 与 Task 登记共用同一把锁。Hang 期间最后一项工作归还时封闭后续登记。
func (n *Engine) FinishWork() {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	n.pending--
	if n.pending == 0 && n.State() == Hang {
		n.state.Store(uint32(Shut))
		close(n.done)
	}
}

// Task 独立执行已接纳工作的收尾。Hang 期间仍可登记，退出后拒绝。
func (n *Engine) Task(fn func()) error {
	if fn == nil {
		return transport.ErrInvalidArgument
	}
	n.waitMu.Lock()
	if n.State() == Shut {
		n.waitMu.Unlock()
		return ErrNodeShutdown
	}
	n.pending++
	n.waitMu.Unlock()
	go func() {
		defer n.FinishWork()
		defer recoverCallback(context.Background())
		fn()
	}()
	return nil
}

// Quiesce 先封闭准入，再通知 Actor 退出。登记关闭钩子期间保留一份等待，
// 防止最后一个实例先退出导致钩子无法追加收尾任务。等待由宿主另行发起。
func (n *Engine) Quiesce() {
	n.life.Lock()
	defer n.life.Unlock()
	switch n.State() {
	case Shut:
		if !n.sealed {
			n.sealed = true
			close(n.done)
		}
		return
	case Hang:
		return
	}
	n.waitMu.Lock()
	n.pending++
	n.state.Store(uint32(Hang))
	n.waitMu.Unlock()
	n.stopActors()
	for _, hook := range n.hooks {
		_ = n.Task(hook)
	}
	n.FinishWork()
}

// Done 在本地工作和全部收尾任务完成后关闭。
func (n *Engine) Done() <-chan struct{} { return n.done }

// WaitQuiesced 由排水执行者调用。即使预算已到，也要先等已接纳工作实际结束，
// 再将期限错误交还宿主，阻止本轮继续写回或签发退出证明。旁路观察者由宿主单独限时。
func (n *Engine) WaitQuiesced(ctx context.Context) error {
	<-n.done
	return ctx.Err()
}
