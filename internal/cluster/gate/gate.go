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
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/network"
)

const controlTimeout = 3 * time.Second

// ErrDeregistrationPending 表示网络已停止，但需保留 Registry 以便继续注销。
var ErrDeregistrationPending = errors.New("gate: deregistration pending")

// Options 的 Server 由本 Gate 独占，Registry 和 Locator 由宿主借出。
// Address 是集群 DRPC 监听地址，玩家入口及包长由 Server 指定。
type Options struct {
	ID, Address string
	Server      *network.Server
	Registry    *registry.Registry
	Locator     *locator.Locator
	Connections int
	Release     bool
	Hooks       Hooks
}

// Hooks 的正文、目标和候选均为回调内只读借用。保留数据须复制。
// Filter 在读协程内处理接入控制，返回 true 才转发合法业务帧。
// 回调内需要断开当前连接时用 Shutdown，不能同步等待自己的退出。
type Hooks struct {
	Connect      func(*network.Conn)
	Filter       func(*network.Conn, int32, int32, []byte, error) bool
	Disconnect   func(*network.Conn)
	Push         func(context.Context, drpc.Session, int64, bool, []byte) (bool, error)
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
	rpc             *drpc.Server
	sending         context.Context
	cancel          context.CancelFunc
	tasks           sync.WaitGroup

	registration sync.Mutex
	member       registry.ServiceInstance
	state        atomic.Uint32
}

// provider 隔离 DRPC 控制入口，接入层只需要按本地 CID 断开连接。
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
	if o.Server == nil || o.Server.Protocol != network.WS && o.Server.Protocol != network.TCP {
		return transport.ErrInvalidArgument
	}
	opts := link.ClientOptions(drpc.Gate, o.ID, o.Release)
	if o.Connections != 0 {
		opts.ConnNum = o.Connections
	}
	nodes, err := link.OpenNodes(ctx, o.Registry, o.Locator, opts, nil)
	if err != nil {
		return err
	}
	g.nodes = nodes
	g.sending, g.cancel = context.WithCancel(context.WithoutCancel(ctx))
	g.rpc, err = drpc.ListenGate(o.Address, drpc.QueueOptions{}, provider{g})
	if err != nil {
		g.cancel()
		return errors.Join(err, nodes.Close())
	}
	o.Server.Hooks = network.Hooks{Connect: g.connect, Receive: g.receive, Disconnect: g.disconnect}
	if err = o.Server.Start(); err != nil {
		g.cancel()
		return errors.Join(err, g.rpc.Close(), nodes.Close())
	}
	g.member = registry.ServiceInstance{ID: o.ID, Name: "gate", Kind: "gate", Alias: "gate", Endpoint: g.rpc.Endpoint()}
	g.registration.Lock()
	err = g.register(ctx, drpc.Work)
	g.registration.Unlock()
	if err != nil {
		g.cancel()
		return errors.Join(err, g.deregister(context.WithoutCancel(ctx)), o.Server.Stop(), g.rpc.Close(), nodes.Close())
	}
	g.started = true
	return nil
}

func (g *Gate) register(ctx context.Context, state drpc.State) error {
	ctx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	g.member.State = state.String()
	err := g.opts.Registry.Register(ctx, &g.member)
	if err == nil {
		g.state.Store(uint32(state))
	}
	return err
}

func (g *Gate) deregister(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, controlTimeout)
	defer cancel()
	return g.opts.Registry.Deregister(ctx, &g.member)
}

// Close 先停止接入和上行提交，再排空物理连接和控制回调，最后等待异步清理。
// 停止后仍允许邮箱凭已取得的资格释放 UID，宿主必须在此之后关闭 Locator。
func (g *Gate) Close() error {
	return g.Shutdown(context.Background())
}

// Shutdown 用调用方的剩余期限更新和撤销登记。即使登记失败，已启动的物理接入也必须关闭。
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
	g.state.Store(uint32(drpc.Hang))
	g.cancel()
	hangErr := g.register(ctx, drpc.Hang)
	g.registration.Unlock()

	stopErr := g.opts.Server.Stop()
	g.state.Store(uint32(drpc.Shut))
	g.removeErr = g.deregister(ctx)
	rpcErr := g.rpc.Close()
	// 两个任务生产者均已停止。普通事件只等待本地投递尝试。
	g.tasks.Wait()
	g.closeErr = errors.Join(hangErr, stopErr, rpcErr, g.nodes.Close())
}

func (g *Gate) current() drpc.State              { return drpc.State(g.state.Load()) }
func (p provider) GetState() (drpc.State, error) { return p.current(), nil }
func (p provider) SetState(state drpc.State) error {
	p.registration.Lock()
	defer p.registration.Unlock()
	if state != drpc.Work && state != drpc.Busy || !p.accepting() {
		return transport.ErrInvalidArgument
	}
	if p.current() == state {
		return nil
	}
	return p.register(context.Background(), state)
}

func (g *Gate) accepting() bool {
	s := g.current()
	return s == drpc.Work || s == drpc.Busy
}

func (g *Gate) ConnectionCount() int64 { return g.sessions.count.Load() }

// HasNode 使用当前 Gate 的实际路由快照，不额外查询注册中心。
func (g *Gate) HasNode(id string) bool { return g.nodes != nil && g.nodes.HasNode(id) }

// Disconnect 只等待物理连接收发与同步断开回调。拒绝接入不依赖可用的 Node。
func (g *Gate) Disconnect(cid int64) error {
	return (provider{g}).Disconnect(context.Background(), drpc.Conn, cid, false)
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
	_ = g.nodes.Trigger(g.sending, drpc.Connected, c.ID(), 0)
	entry.binding.Unlock()
}

func (g *Gate) disconnect(c *network.Conn) {
	// Stop 可早于读协程启动，此时网络仍回调 Disconnect，但没有配对的接入。
	if g.sessions.find(drpc.Conn, c.ID()) == nil {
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
		_ = g.nodes.Trigger(ctx, drpc.Disconnected, cid, uid)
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
	err = g.nodes.Deliver(g.sending, "", c.ID(), c.UID(), route, b)
	switch {
	case err == nil:
	case errors.Is(err, link.ErrNotFoundRoute):
		g.failure("route")
	case errors.Is(err, link.ErrNotFoundEndpoint):
		g.failure("endpoint")
	case errors.Is(err, context.Canceled) && g.sending.Err() != nil:
		g.failure("shutdown")
	default:
		g.failure("delivery")
	}
}

func (p provider) lookup(kind drpc.Session, id int64) (*connection, error) {
	if p.current() == drpc.Shut {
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

func (p provider) Disconnect(_ context.Context, kind drpc.Session, id int64, force bool) error {
	c, err := p.lookup(kind, id)
	if err != nil {
		return err
	}
	return c.Close(force)
}

func (p provider) GetIP(_ context.Context, kind drpc.Session, id int64) (string, error) {
	c, err := p.lookup(kind, id)
	if err != nil {
		return "", err
	}
	host, _, err := net.SplitHostPort(c.RemoteAddr().String())
	return host, err
}

func (p provider) IsOnline(_ context.Context, kind drpc.Session, id int64) (bool, error) {
	_, err := p.lookup(kind, id)
	if errors.Is(err, transport.ErrNotFoundSession) {
		return false, nil
	}
	return err == nil, err
}

func (p provider) Stat(_ context.Context, kind drpc.Session) (int64, error) {
	if p.current() == drpc.Shut {
		return 0, net.ErrClosed
	}
	if kind == drpc.Conn {
		return p.ConnectionCount(), nil
	}
	if kind != drpc.User {
		return 0, transport.ErrInvalidArgument
	}
	p.sessions.mu.RLock()
	defer p.sessions.mu.RUnlock()
	return int64(len(p.sessions.users)), nil
}
