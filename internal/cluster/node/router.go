package node

import (
	"context"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
)

type RouteHandler func(Context)

type RouteOptions struct {
	Internal, Stateful, Authorized bool
}

type routeEntry struct {
	options RouteOptions
	handler RouteHandler
	method  *actorMethod
}

// AddRouteHandler 只登记由 Node 处理的入口。Actor 方法通过 Kind.Expose 发布。
func (n *Node) AddRouteHandler(id int32, fn RouteHandler, opts RouteOptions) error {
	if !n.configuring() {
		return ErrIllegalOperation
	}
	if fn == nil || n.routes[id] != nil {
		return ErrInvalidRoutes
	}
	n.routes[id] = &routeEntry{options: opts, handler: fn}
	return nil
}

func (n *Node) AddEventHandler(event drpc.Event, fn RouteHandler) error {
	if !n.configuring() {
		return ErrIllegalOperation
	}
	if event == 0 || fn == nil || n.events[event] != nil {
		return transport.ErrInvalidArgument
	}
	n.events[event] = fn
	return nil
}

// Deliver 提交跨 Node 的单向消息。调用者只取得本地发送结果。
func (n *Node) Deliver(ctx context.Context, nid string, uid int64, m link.Message) error {
	if n.State() == drpc.Shut {
		return ErrNodeShutdown
	}
	if nid == n.opts.ID {
		return ErrIllegalOperation
	}
	b, err := m.Pack(n.opts.Codec)
	if err != nil {
		return err
	}
	return n.nodes.Deliver(ctx, nid, 0, uid, m.Route, b)
}

// Deliver 接管完整上行帧。仅在共享 Router 前做已登记入口和有状态归属校验。
// 业务来源由静态入口核验。失败计数止于交给 Router，后续由方法观测接管。
func (p provider) Deliver(ctx context.Context, gid, nid string, cid, uid int64, b *buffer.Buffer) error {
	reject := func(reason string, err error) error {
		b.Release()
		if fn := p.opts.Failure; fn != nil {
			fn(reason)
		}
		return err
	}
	if p.State() == drpc.Shut {
		return reject("shutdown", ErrNodeShutdown)
	}
	id, seq, data, err := p.opts.Codec.ExtractMessage(b)
	if err != nil {
		return reject("unpack", err)
	}
	entry := p.routes[id]
	if entry == nil {
		return reject("route", nil)
	}
	if entry.options.Stateful {
		if uid == 0 {
			return reject("uid", transport.ErrInvalidArgument)
		}
		owner, err := p.nodes.LocateNode(ctx, uid, p.opts.Name)
		if err != nil {
			return reject("locate", err)
		}
		if owner != p.opts.ID {
			return reject("session", transport.ErrNotFoundSession)
		}
	}
	r := p.request()
	r.gid, r.nid, r.cid, r.uid = gid, nid, cid, uid
	r.route, r.seq, r.frame, r.data = id, seq, b, data
	r.entry = entry
	r.method = entry.method
	select {
	case p.queue <- r:
		return nil
	case <-p.done:
		r.release()
		if fn := p.opts.Failure; fn != nil {
			fn("enqueue")
		}
		return ErrNodeShutdown
	}
}

func (p provider) Trigger(_ context.Context, gid string, cid, uid int64, event drpc.Event) error {
	if p.State() == drpc.Shut {
		return ErrNodeShutdown
	}
	if p.events[event] == nil {
		return nil
	}
	r := p.request()
	r.gid, r.cid, r.uid, r.event = gid, cid, uid, event
	select {
	case p.triggers <- r:
		return nil
	case <-p.done:
		r.release()
		return ErrNodeShutdown
	}
}

// dispatch 保留 Node 的两条入口队列。每轮只顺手消费已到达的请求，最多 64 条。
func (n *Node) dispatch() {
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
			n.handle(r, n.events[r.event])
		}
	}
}

func (n *Node) handle(r *request, fn RouteHandler) {
	n.current = r
	r.invoke(fn)
	if n.current != nil {
		n.current = nil
		r.finish()
	}
}

// 仅 Node 事件处理器显式 Next 时广播。每个接收者独占副本，失败不等空位。
func (n *Node) broadcastEvent(r *request) {
	for _, k := range n.kinds {
		if k.events[r.event] == nil {
			continue
		}
		k.mu.RLock()
		for _, a := range k.actors {
			c := n.request()
			c.ctx, c.gid, c.cid, c.uid, c.event = r.ctx, r.gid, r.cid, r.uid, r.event
			if err := a.send(c, false); err != nil {
				c.release()
			}
		}
		k.mu.RUnlock()
	}
}
