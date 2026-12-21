// Package node 管理一个服务的静态分派、Actor 实例和关闭等待。
// 来源为 Due cluster/node，许可见 tx/third_party/due/LICENSE。
package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/mesh"
	"github.com/ngnl47/tx/internal/transport/packet"
	"google.golang.org/grpc"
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

// Options 由服务装配方提供。Registry、Locator 和定向 Mesh 客户端由所属服务的 Cluster 借出。
// Codec 只处理通信包头，正文由应用的 Unmarshal 解码。
type Options struct {
	ID, Name             string
	Address, MeshAddress string
	Registry             *registry.Registry
	Locator              *locator.Locator
	Mesh                 *cluster.Mesh
	ServerOptions        []grpc.ServerOption
	Codec                *packet.Codec
	Unmarshal            func([]byte, any) error
	Release              bool
	Failure              func(string)
	PostRoute            RouteHandler
	// BindContext 使用接收方能力，独立运行的内核可不装配。
	BindContext func(context.Context) context.Context
}

// Node 只启动一次。启动前在同一协程完成装配，启动后只读路由和方法表。
type Node struct {
	opts     Options
	kinds    map[string]*ActorKind
	routes   map[int32]*routeEntry
	events   map[drpc.Event]RouteHandler
	services []service
	hooks    []func()

	nodes   *link.Nodes
	gates   *link.Gates
	rpc     *drpc.Server
	mesh    *mesh.Server
	served  chan error
	members []registry.ServiceInstance

	// 单向消息没有父请求，复用本实例只读的起始上下文。
	inbound    context.Context
	pool       sync.Pool
	queue      chan *request
	triggers   chan *request
	current    *request // 只由串行 Router 读写
	dispatcher sync.WaitGroup

	life        sync.Mutex
	sealed      bool
	published   atomic.Bool // 首次登记整批成功后才允许本地持久绑定。
	state       atomic.Uint32
	waitMu      sync.Mutex
	pending     int
	done        chan struct{}
	closeErr    error
	destroyOnce sync.Once
	destroyErr  error
}

func New(opts Options) *Node {
	n := &Node{opts: opts, kinds: make(map[string]*ActorKind), routes: make(map[int32]*routeEntry), events: make(map[drpc.Event]RouteHandler), done: make(chan struct{})}
	n.inbound = n.bindContext(context.Background())
	n.pool.New = func() any { return &request{node: n} }
	return n
}

func (n *Node) bindContext(ctx context.Context) context.Context {
	if n.opts.BindContext != nil {
		return n.opts.BindContext(ctx)
	}
	return ctx
}

// BindContext 在冷激活核验前切换到目标实例，调用者仍持有原上下文。
func BindContext(v *View, ctx context.Context) context.Context {
	return v.n.bindContext(ctx)
}

func (n *Node) State() drpc.State { return drpc.State(n.state.Load()) }
func (n *Node) configuring() bool { return !n.sealed && n.State() == drpc.Shut }

// Nodes 和 Gates 借给宿主的接线层。只有 Node 能关闭这两个客户端。
func (n *Node) Nodes() *link.Nodes { return n.nodes }
func (n *Node) Gates() *link.Gates { return n.gates }

// OnClose 的回调可登记收尾任务，不能同步等待所在 Node 退出。
func (n *Node) OnClose(fn func()) error {
	if !n.configuring() || fn == nil {
		return ErrIllegalOperation
	}
	n.hooks = append(n.hooks, fn)
	return nil
}

// admitActor 在 Kind 锁内调用，取得计数锁后复核取消与冷建资格。
// 关闭方进入 Hang 后先释放计数锁，再逐 Kind 扫描。
func (n *Node) admitActor(ctx context.Context) error {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.actorAdmission(false); err != nil {
		return err
	}
	n.pending++
	return nil
}

// adjust 也接收位置订阅的增减，首次通知可以早于 Work。不能在计数锁内回调 Link。
// 最后一次归还与收尾任务登记使用同一把锁，关闭后不能重新增加等待。
func (n *Node) adjust(delta int) {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	select {
	case <-n.done:
		return
	default:
	}
	n.pending += delta
	if n.pending == 0 && n.State() == drpc.Hang {
		n.state.Store(uint32(drpc.Shut))
		close(n.done)
	}
}

// Task 独立执行已接纳工作的收尾。Hang 期间仍可登记，退出后拒绝。
func (n *Node) Task(fn func()) error {
	if fn == nil {
		return transport.ErrInvalidArgument
	}
	n.waitMu.Lock()
	if n.State() == drpc.Shut {
		n.waitMu.Unlock()
		return ErrNodeShutdown
	}
	n.pending++
	n.waitMu.Unlock()
	go func() {
		defer n.adjust(-1)
		defer recoverCallback(context.Background())
		fn()
	}()
	return nil
}

// Quiesce 关闭 Actor 准入，保留通信资源。关闭本身也占一个等待名额，
// 防止最后一个实例先退出，导致关闭钩子无法登记收尾任务。
func (n *Node) Quiesce() error {
	n.life.Lock()
	defer n.life.Unlock()
	switch n.State() {
	case drpc.Shut:
		if !n.sealed {
			n.sealed = true
			close(n.done)
		}
		return n.closeErr
	case drpc.Hang:
		return n.closeErr
	}
	// 启动回滚要等本地工作和关闭钩子，但不能将未公布的成员登记为 Hang。
	n.waitMu.Lock()
	n.pending++
	n.state.Store(uint32(drpc.Hang))
	n.waitMu.Unlock()
	n.stopActors()
	if n.published.Load() {
		n.closeErr = n.publish(context.Background(), drpc.Hang)
	}
	for _, hook := range n.hooks {
		_ = n.Task(hook)
	}
	n.adjust(-1)
	return n.closeErr
}

// ReleaseNodeBindings 只解除本地退出等待。保留已接纳工作需要的位置缓存及远端绑定。
func (n *Node) ReleaseNodeBindings() error {
	switch n.State() {
	case drpc.Hang:
		n.nodes.ReleaseNodeBindings()
	case drpc.Shut:
	default:
		return ErrIllegalOperation
	}
	return nil
}

// Close 等待全部退出义务。宿主在所有服务关闭准入后另行调用 ReleaseNodeBindings。
func (n *Node) Close() error {
	err := n.Quiesce()
	<-n.done
	return err
}

// DrainResponses 等待已接受的 Mesh 调用完成响应发送。Actor 执行完毕时响应可能还在编码。
func (n *Node) DrainResponses(ctx context.Context) error {
	if n.mesh == nil {
		return nil
	}
	return n.mesh.Drain(ctx)
}

// Destroy 由宿主在最终写回后调用。启动回滚也走同一条等待路径，不代替正常退出确认。
func (n *Node) Destroy() error {
	n.destroyOnce.Do(func() {
		err := n.Quiesce()
		releaseErr := n.ReleaseNodeBindings()
		<-n.done
		n.destroyErr = errors.Join(err, releaseErr, n.shutdown())
	})
	return n.destroyErr
}

// HangError 在写回延期时读取已完成的登记结果，销毁后由宿主保存完整的关闭结果。
func (n *Node) HangError() error {
	n.life.Lock()
	defer n.life.Unlock()
	return n.closeErr
}
