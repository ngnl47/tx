package node

import (
	"context"
	"sync"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/drpc"
)

// ActorHandler 在本代邮箱内执行。同一方法会并发处理不同实体，实体身份取自 Context.Actor。
// Submit 传入独占载荷，原生消息通过 Context.Parse 读取。返回的响应字节必须脱离可变业务状态。
type ActorHandler func(Context, any) ([]byte, error)

// ActorRoute 只声明允许进入 Node Router 的方法。Handler 检查来源后调用 Context.Next，
// 失败时仍持有原请求。Bound 按玩家绑定选择实例，否则按传输 UID 只查已有实例。
// Discard 只处理成功交付但尚未开工就被丢弃的消息。
type ActorRoute struct {
	RouteOptions
	Handler RouteHandler
	Bound   bool
	Discard RouteHandler
}

type actorMethod struct {
	kind    *ActorKind
	handle  ActorHandler
	bound   bool
	discard RouteHandler
}

// ActorCounters 只在实例表新增或删除时计数。实现须支持并发，只做内存递增，
// 不阻塞、不抛出 panic、不回调 Kind。停止请求和复用已有实例都不触发计数。
type ActorCounters interface {
	Activated()
	Removed()
}

// ActorKind 持有启动前装配的方法和本节点唯一的同类实例表。装配串行完成，启动后方法只读。
type ActorKind struct {
	node     *Node
	name     string
	capacity int
	counters ActorCounters
	methods  map[int32]*actorMethod
	events   map[drpc.Event]RouteHandler

	mu       sync.RWMutex
	actors   map[int64]*Actor
	bindings map[int64]*Actor
}

// RegisterActorKind 在 Node 启动前登记一种 Actor，capacity 是每个实例的邮箱容量。
// counters 可为 nil，按 Kind 共享，不参与实例准入。
func (n *Node) RegisterActorKind(name string, capacity int, counters ActorCounters) (*ActorKind, error) {
	if !n.configuring() {
		return nil, ErrIllegalOperation
	}
	if name == "" || capacity <= 0 {
		return nil, transport.ErrInvalidArgument
	}
	if n.kinds[name] != nil {
		return nil, ErrActorExists
	}
	k := &ActorKind{
		node: n, name: name, capacity: capacity, counters: counters,
		methods: make(map[int32]*actorMethod),
		actors:  make(map[int64]*Actor),
	}
	n.kinds[name] = k
	return k, nil
}

// AddMethod 注册共享方法，不向服务发现或 Node Router 发布路由。
func (k *ActorKind) AddMethod(route int32, fn ActorHandler) error {
	if !k.node.configuring() {
		return ErrIllegalOperation
	}
	if fn == nil || k.methods[route] != nil {
		return transport.ErrInvalidArgument
	}
	k.methods[route] = &actorMethod{kind: k, handle: fn}
	return nil
}

// Expose 将已登记的方法绑定到现有 Router。装配时解析一次，执行时不再按路由查找。
func (k *ActorKind) Expose(route int32, entry ActorRoute) error {
	if !k.node.configuring() {
		return ErrIllegalOperation
	}
	var (
		m      = k.methods[route]
		routes = k.node.routes
	)
	if m == nil || entry.Handler == nil || routes[route] != nil {
		return ErrInvalidRoutes
	}
	// 入口策略只属于 Router。本地直投复用同一 Handler，不继承公开入口的丢弃回调。
	published := *m
	published.bound, published.discard = entry.Bound, entry.Discard
	routes[route] = &routeEntry{options: entry.RouteOptions, handler: entry.Handler, method: &published}
	return nil
}

// AddEventHandler 订阅 Node 事件副本。是否广播由全局事件处理器调用 Next 决定。
func (k *ActorKind) AddEventHandler(event drpc.Event, fn RouteHandler) error {
	if !k.node.configuring() {
		return ErrIllegalOperation
	}
	if fn == nil || k.events[event] != nil {
		return transport.ErrInvalidArgument
	}
	if k.events == nil {
		k.events = make(map[drpc.Event]RouteHandler)
	}
	k.events[event] = fn
	return nil
}

// Lookup 只查本地实例。只有正常提供服务且确实缺失时返回 ErrNotFoundActor。
func (k *ActorKind) Lookup(id int64) (*Actor, error) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.lookup(id)
}

func (k *ActorKind) lookup(id int64) (*Actor, error) {
	if id <= 0 {
		return nil, transport.ErrInvalidArgument
	}
	a := k.actors[id]
	if err := k.node.actorAdmission(a != nil); err != nil {
		return nil, err
	}
	if a == nil {
		return nil, ErrNotFoundActor
	}
	if a.stopped() {
		return nil, ErrActorNotStarted
	}
	return a, nil
}

// Activate 仅供获准冷建的入口调用。宿主与业务权限由调用方在锁外核验。
// 返回的布尔值只表示本次调用新建了实例。Busy 可复用已有实例，不能冷建。
func (k *ActorKind) Activate(ctx context.Context, id int64) (*Actor, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if a, err := k.lookup(id); err != ErrNotFoundActor {
		return a, false, err
	}
	n := k.node
	if err := n.admitActor(ctx); err != nil {
		return nil, false, err
	}
	a := &Actor{kind: k, id: id, mailbox: make(chan *request, k.capacity), stop: make(chan struct{}), done: make(chan struct{})}
	k.actors[id] = a
	if k.counters != nil {
		k.counters.Activated()
	}
	go a.dispatch()
	return a, true, nil
}

// actorAdmission 统一判断本地查找和发布资格。Busy 只允许访问已有实例，
// 未命中时拒绝冷访问，避免上层据此核验宿主或生成业务缺失结果。
func (n *Node) actorAdmission(existing bool) error {
	switch n.State() {
	case drpc.Work:
		return nil
	case drpc.Busy:
		if existing {
			return nil
		}
		return ErrNodeBusy
	default:
		return ErrNodeShutdown
	}
}

// stopActors 不在锁内等待执行者。Node 沿用原等待计数确认全部退出。
func (n *Node) stopActors() {
	for _, k := range n.kinds {
		k.mu.RLock()
		for _, a := range k.actors {
			a.RequestStop()
		}
		k.mu.RUnlock()
	}
}

// Bind 把玩家绑定到本代。按实体 ID 直接访问的 Kind 不需要登记玩家。
func (a *Actor) Bind(uid int64) error {
	if uid <= 0 {
		return transport.ErrInvalidArgument
	}
	k := a.kind
	k.mu.Lock()
	defer k.mu.Unlock()
	if !a.active() {
		return ErrActorNotStarted
	}
	if k.bindings == nil {
		k.bindings = make(map[int64]*Actor)
	}
	if old := k.bindings[uid]; old != nil {
		delete(old.members, uid)
	}
	if a.members == nil {
		a.members = make(map[int64]struct{})
	}
	k.bindings[uid] = a
	a.members[uid] = struct{}{}
	return nil
}

// Unbind 只解除仍指向本代的绑定，迟到的清理不能影响玩家的新目标。
func (a *Actor) Unbind(uid int64) bool {
	k := a.kind
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.bindings[uid] != a {
		return false
	}
	delete(k.bindings, uid)
	delete(a.members, uid)
	return true
}

// LookupBound 根据玩家身份取得当前绑定的实例，不按正文重新寻址。
func (k *ActorKind) LookupBound(uid int64) (*Actor, error) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	a := k.bindings[uid]
	if err := k.node.actorAdmission(a != nil); err != nil {
		return nil, err
	}
	if a == nil {
		return nil, ErrNotBindActor
	}
	if a.stopped() {
		return nil, ErrActorNotStarted
	}
	return a, nil
}

// retire 在同一临界区内交还执行权。只有此处可以从实例表移除本代。
func (a *Actor) retire() {
	k := a.kind
	k.mu.Lock()
	for uid := range a.members {
		delete(k.bindings, uid)
	}
	a.members = nil
	delete(k.actors, a.id)
	if k.counters != nil {
		k.counters.Removed()
	}
	k.node.adjust(-1)
	close(a.done)
	k.mu.Unlock()
}
