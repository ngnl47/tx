package actorruntime

import (
	"sync"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// Router 只在装配单向接收时存在，借用本实例的请求池和方法表。通信方负责接收及实际回包。
type Router struct {
	engine          *Engine
	reply           func(Context, packet.Message) error
	post            RouteHandler
	Routes          map[int32]*routeEntry
	Events          map[transport.Event]RouteHandler
	queue, triggers chan *request
	current         *request // 仅有序分派协程持有
	dispatcher      sync.WaitGroup
}

// Attach 在业务登记方法之前接入本实例的单向入口。
func (n *Engine) Attach(reply func(Context, packet.Message) error, post RouteHandler) *Router {
	r := &Router{engine: n, reply: reply, post: post, Routes: make(map[int32]*routeEntry), Events: make(map[transport.Event]RouteHandler)}
	n.router = r
	return r
}

// Stop 由最后一个接收者退出后调用。
func (n *Router) Stop() {
	if n.queue != nil {
		close(n.queue)
	}
	if n.triggers != nil {
		close(n.triggers)
	}
	n.dispatcher.Wait()
}

func (r *routeEntry) IsActor() bool { return r.method != nil }

type RouteHandler func(Context)

type RouteOptions struct {
	Internal, Stateful, Authorized bool
}

type routeEntry struct {
	Options   RouteOptions
	handler   RouteHandler
	admission *Admission
	method    *actorMethod
}

// Start 在公布前按整个实例选择数据入口。普通路由也能转投同一 Actor，
// 逐方法或逐 Kind 绕过队列都会让后来的消息抢先入箱。事件独立按需订阅。
func (n *Router) Start() {
	for _, entry := range n.Routes {
		if entry.admission == nil || n.post != nil {
			n.queue = make(chan *request, 10240)
			break
		}
	}
	if len(n.Events) != 0 {
		n.triggers = make(chan *request, 10240)
	}
	if n.queue != nil || n.triggers != nil {
		n.dispatcher.Go(n.dispatch)
	}
}

// AddRouteHandler 只登记普通分派的入口。Actor 方法通过 Kind.Expose 发布。
func (n *Router) AddRouteHandler(id int32, fn RouteHandler, opts RouteOptions) error {
	if !n.engine.configuring() {
		return ErrIllegalOperation
	}
	if fn == nil || n.Routes[id] != nil {
		return ErrInvalidRoutes
	}
	n.Routes[id] = &routeEntry{Options: opts, handler: fn}
	return nil
}

func (n *Router) AddEventHandler(event transport.Event, fn RouteHandler) error {
	if !n.engine.configuring() {
		return ErrIllegalOperation
	}
	if event == 0 || fn == nil || n.Events[event] != nil {
		return transport.ErrInvalidArgument
	}
	n.Events[event] = fn
	return nil
}

// Deliver 接管已核验路由的正文。失败时由当前入口归还，成功后由最后的持有者归还。
func (n *Router) Deliver(entry *routeEntry, source string, gate bool, cid, uid int64, route, seq int32, body *buffer.Buffer) error {
	r := n.engine.request()
	if gate {
		r.gid, r.cid = source, cid
	} else {
		r.nid = source
	}
	r.uid, r.route, r.seq = uid, route, seq
	r.frame, r.data = body, body.Bytes()
	r.entry = entry
	r.method = entry.method
	if n.queue == nil {
		r.forward(entry.admission)
		return nil
	}
	select {
	case n.queue <- r:
		return nil
	case <-n.engine.done:
		r.release()
		return ErrNodeShutdown
	}
}

func (n *Router) Trigger(gid string, cid, uid int64, event transport.Event) {
	if n.engine.State() == Shut {
		return
	}
	if n.Events[event] == nil {
		return
	}
	r := n.engine.request()
	r.gid, r.cid, r.uid, r.event = gid, cid, uid, event
	select {
	case n.triggers <- r:
		return
	case <-n.engine.done:
		r.release()
		return
	}
}

// dispatch 只消费实际装配的队列。每轮只顺手消费已到达的请求，最多 64 条。
func (n *Router) dispatch() {
	queue, events := n.queue, n.triggers
	for queue != nil || events != nil {
		select {
		case r, ok := <-queue:
			if !ok {
				queue = nil
				continue
			}
			n.handle(r, r.entry.handler)
		batch:
			for i := 1; i < 64; i++ {
				select {
				case r, ok := <-queue:
					if !ok {
						queue = nil
						break batch
					}
					n.handle(r, r.entry.handler)
				default:
					break batch
				}
			}
		case r, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			n.handle(r, n.Events[r.event])
		}
	}
}

func (n *Router) handle(r *request, fn RouteHandler) {
	if r.entry != nil && r.entry.admission != nil {
		r.forward(r.entry.admission)
		return
	}
	n.current = r
	r.invoke(fn)
	if n.current != nil {
		n.current = nil
		r.finish()
	}
}

// 仅服务事件处理器显式 Next 时广播。每个接收者独占副本，失败不等空位。
func (n *Router) broadcastEvent(r *request) {
	for _, k := range n.engine.kinds {
		if k.events[r.event] == nil {
			continue
		}
		k.mu.RLock()
		for _, a := range k.actors {
			c := n.engine.request()
			c.ctx, c.gid, c.cid, c.uid, c.event = r.ctx, r.gid, r.cid, r.uid, r.event
			if err := a.send(c, false); err != nil {
				c.release()
			}
		}
		k.mu.RUnlock()
	}
}
