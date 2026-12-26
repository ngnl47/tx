// Package gate 管理玩家物理接入、UID 归属和集群投递，逻辑会话由接入方委托。
// 来源为 Due cluster/gate，许可见 tx/third_party/due/LICENSE。
package gate

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/oneway"
	txlog "github.com/ngnl47/tx/log"
)

const controlTimeout = 3 * time.Second

// ErrDeregistrationPending 表示网络已停止，但需保留 Members 以便继续注销。
var ErrDeregistrationPending = errors.New("gate: deregistration pending")

// Options 的 Server 由本 Gate 独占，Members 和 Locator 由宿主借出。
// Address 是集群单向通信的监听地址，玩家入口及包长由 Server 指定。
type Options struct {
	ID, Address string
	Server      *network.Server
	OneWay      *link.OneWay
	Members     *membership.Handle
	Locator     *locator.Locator
	Connections int
	Hooks       Hooks
}

// Hooks 的正文、目标和候选均为回调内只读借用。保留数据须复制。
// Filter 在读协程内处理接入控制，返回 true 才转发合法业务帧。
// 回调内需要断开当前连接时用 Shutdown，不能同步等待自己的退出。
type Hooks struct {
	Connect      func(*network.Conn)
	Filter       func(*network.Conn, int32, int32, []byte, error) bool
	Disconnect   func(*network.Conn)
	Push         func(context.Context, oneway.Session, int64, bool, []byte) (bool, error)
	BatchPush    func(context.Context, BatchPushRequest, []BatchRecipient, []byte) (BatchPushResult, error)
	Subscription func(context.Context, SubscriptionRequest) ([]int64, error)
	Failure      func(string)
}

type Gate struct {
	opts     Options
	sessions sessions
	bindings bindingLocks

	life            sync.Mutex
	started, closed bool
	closeErr        error
	removeErr       error
	nodes           *link.Nodes
	listener        *oneway.Server
	sending         context.Context
	cancel          context.CancelFunc
	tasks           sync.WaitGroup

	registration sync.Mutex
	member       membership.Member
	state        atomic.Uint32
}

// provider 复用 Gate 的本地控制和投递逻辑，供 Unary 命令与单向接入调用。
type provider struct{ *Gate }

func New(opts Options) *Gate {
	return &Gate{opts: opts, sessions: newSessions()}
}

// Start 单次启动。先取得完整路由与监听端口，登记成功后才接纳玩家。
// 失败时收回本实例已取得的监听、观察者和登记，不释放共享资源。
func (g *Gate) Start(ctx context.Context) error {
	g.life.Lock()
	defer g.life.Unlock()
	if g.started || g.closed {
		return errors.New("gate: already started or closed")
	}
	o := g.opts
	if o.Server == nil || o.Server.Codec == nil || o.Server.Protocol != network.WS && o.Server.Protocol != network.TCP {
		return transport.ErrInvalidArgument
	}
	if o.OneWay == nil {
		g.opts.OneWay = link.NewOneWay(o.Members, link.Options{ID: o.ID, Codec: o.Server.Codec, Connections: o.Connections})
	}
	var err error
	g.nodes, g.listener, err = g.opts.OneWay.PrepareGate(ctx, o.Locator, o.Address, o.Hooks.Failure, provider{g}.receive)
	if err != nil {
		return err
	}
	g.sending, g.cancel = context.WithCancel(context.WithoutCancel(ctx))
	o.Server.Hooks = network.Hooks{Connect: g.connect, Receive: g.receive, Disconnect: g.disconnect}
	if err = o.Server.Start(); err != nil {
		g.cancel()
		return errors.Join(err, g.listener.Close(), g.opts.OneWay.ReleaseGate())
	}
	g.member = membership.Member{ID: o.ID, Name: "gate", Kind: "gate", Alias: "gate", Endpoint: g.listener.Endpoint()}
	g.registration.Lock()
	if o.Members.Shared() {
		g.member.State = membership.Work.String()
		if o.Server.Protocol == network.WS {
			g.member.Listeners = map[string]string{"gate.websocket": o.Server.Addr()}
		}
		err = o.Members.Prepare(g.member, func() {
			g.state.Store(uint32(membership.Work))
			g.listener.Start()
		})
	} else {
		err = g.register(ctx, membership.Work)
		if err == nil {
			g.listener.Start()
		}
	}
	g.registration.Unlock()
	if err != nil {
		g.cancel()
		return errors.Join(err, g.deregister(context.WithoutCancel(ctx)), o.Server.Stop(), g.listener.Close(), g.opts.OneWay.ReleaseGate())
	}
	g.started = true
	return nil
}

func (g *Gate) register(ctx context.Context, state membership.State) error {
	ctx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	g.member.State = state.String()
	err := g.opts.Members.Register(ctx, &g.member)
	if err == nil {
		g.state.Store(uint32(state))
	}
	return err
}

func (g *Gate) deregister(parent context.Context) error {
	// 联合登记同时承载 Unary 端点。无论启动回滚还是正常关闭，都只由宿主撤销租约。
	if g.opts.Members.Shared() {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, controlTimeout)
	defer cancel()
	err := g.opts.Members.Deregister(ctx, &g.member)
	txlog.DebugContext(ctx, "gate deregistration returned", "instanceID", g.opts.ID, "err", err)
	return err
}

// Close 先停止接入和上行提交，再排空物理连接和控制回调，最后等待异步清理。
// 停止后仍允许邮箱凭已取得的资格释放 UID，宿主必须在此之后关闭 Locator。
func (g *Gate) Close() error {
	return g.Shutdown(context.Background())
}

// Shutdown 停止物理接入。独立登记由 Gate 撤销，联合登记随宿主交接结束。
func (g *Gate) Shutdown(ctx context.Context) error {
	g.life.Lock()
	defer g.life.Unlock()
	if !g.closed {
		g.closed = true
		if g.started {
			g.shutdown(ctx)
		}
	} else if g.removeErr != nil {
		g.removeErr = g.deregister(ctx)
	}
	if g.removeErr != nil {
		return errors.Join(g.closeErr, ErrDeregistrationPending, g.removeErr)
	}
	return g.closeErr
}

func (g *Gate) shutdown(ctx context.Context) {
	g.registration.Lock()
	published := g.accepting()
	g.state.Store(uint32(membership.Hang))
	// Hang 已封闭准入。后续命令可立即拒绝，无需等待登记 I/O。
	g.registration.Unlock()
	g.cancel()
	var hangErr error
	if published {
		hangErr = g.register(ctx, membership.Hang)
	}

	stopErr := g.opts.Server.Stop()
	g.state.Store(uint32(membership.Shut))
	g.removeErr = g.deregister(ctx)
	listenerErr := g.listener.Close()
	// 物理接入与单向通信已停，Hang 已封闭新确认命令。等待在途命令和派生清理任务。
	g.tasks.Wait()
	g.closeErr = errors.Join(hangErr, stopErr, listenerErr, g.opts.OneWay.ReleaseGate())
}

func (g *Gate) current() membership.State { return membership.State(g.state.Load()) }
func (g *Gate) accepting() bool {
	s := g.current()
	return s == membership.Work || s == membership.Busy
}

func (g *Gate) ConnectionCount() int64 { return g.sessions.count.Load() }

// BoundUserCount 只统计本地仍绑定物理连接的 UID，不含短断保留的逻辑会话。
func (g *Gate) BoundUserCount() int64 {
	g.sessions.mu.RLock()
	defer g.sessions.mu.RUnlock()
	return int64(len(g.sessions.users))
}

// HasNode 使用当前 Gate 的实际路由快照，不额外查询注册中心。
func (g *Gate) HasNode(id string) bool { return g.nodes != nil && g.nodes.HasNode(id) }

// Disconnect 只等待物理连接收发与同步断开回调。拒绝接入不依赖可用的 Node。
func (g *Gate) Disconnect(cid int64) error {
	c, err := (provider{g}).lookup(oneway.Conn, cid)
	if err != nil {
		return err
	}
	return c.Close(false)
}

func (g *Gate) connect(c *network.Conn) {
	if !g.accepting() {
		c.Shutdown(true)
		return
	}
	entry := &connection{Conn: c}
	// 首次 Bind 不能抢在 Connect 的本地投递之前。
	entry.binding.Lock()
	g.sessions.add(entry)
	if fn := g.opts.Hooks.Connect; fn != nil {
		fn(c)
	}
	// 允许没有事件订阅者。单个目标投递失败由 Link 记录。
	_ = g.nodes.Trigger(g.sending, oneway.Connected, c.ID(), 0)
	entry.binding.Unlock()
}

func (g *Gate) disconnect(c *network.Conn) {
	// Stop 可早于读协程启动，此时网络仍回调 Disconnect，但没有配对的接入。
	if g.sessions.find(oneway.Conn, c.ID()) == nil {
		return
	}
	if fn := g.opts.Hooks.Disconnect; fn != nil {
		fn(c)
	}
	cid, uid := c.ID(), g.sessions.remove(c)
	g.tasks.Go(func() {
		if uid != 0 {
			lock := g.bindings.lock(uid)
			defer lock.unlock()
			g.cleanup(uid, lock)
		}
		ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
		defer cancel()
		_ = g.nodes.Trigger(ctx, oneway.Disconnected, cid, uid)
	})
}

func (g *Gate) failure(reason string) {
	if fn := g.opts.Hooks.Failure; fn != nil {
		fn(reason)
	}
}

// receive 读取一次包头。控制帧由本端释放，业务帧完整移交 Link，失败也不二次释放。
func (g *Gate) receive(c *network.Conn, b *buffer.Buffer) {
	if g.sending.Err() != nil {
		b.Release()
		g.failure("shutdown")
		return
	}
	route, seq, data, err := g.opts.Server.Codec.ExtractMessage(b)
	if err != nil {
		g.failure("unpack")
	}
	// 解包失败也交给接入方回复拒绝帧，但绝不转给 Node。
	forward := true
	if fn := g.opts.Hooks.Filter; fn != nil {
		forward = fn(c, route, seq, data, err)
	}
	if err != nil || !forward {
		b.Release()
		return
	}
	err = g.nodes.Deliver(g.sending, c.ID(), c.UID(), route, b)
	switch {
	case err == nil, errors.Is(err, link.ErrNotFoundUserLocation):
		// 未绑定的玩家上行沿用丢弃语义。
		return
	case errors.Is(err, link.ErrNotFoundRoute):
		g.failure("route")
	case errors.Is(err, link.ErrNotFoundEndpoint):
		g.failure("endpoint")
	case errors.Is(err, context.Canceled) && g.sending.Err() != nil:
		g.failure("shutdown")
	case errors.Is(err, oneway.ErrFull), errors.Is(err, oneway.ErrDirectoryUnavailable), errors.Is(err, net.ErrClosed):
		g.failure("send_rejected")
	default:
		g.failure("delivery")
	}
}

func (p provider) lookup(kind oneway.Session, id int64) (*connection, error) {
	if p.current() == membership.Shut {
		return nil, net.ErrClosed
	}
	if !validKind(kind) {
		return nil, transport.ErrInvalidArgument
	}
	c := p.sessions.find(kind, id)
	if c == nil {
		return nil, transport.ErrNotFoundSession
	}
	return c, nil
}

func (p provider) IsOnline(_ context.Context, kind oneway.Session, id int64) (bool, error) {
	_, err := p.lookup(kind, id)
	if errors.Is(err, transport.ErrNotFoundSession) {
		return false, nil
	}
	return err == nil, err
}
