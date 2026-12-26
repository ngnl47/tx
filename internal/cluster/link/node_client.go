package link

import (
	"context"
	"errors"
	"math/rand/v2"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
)

// Nodes 供 Gate 投递上行和连接事件，或供 Node 定向投递内部消息。
type Nodes struct {
	peers
}

// OpenNodes 打开成员视图并订阅实体归属变化。
func OpenNodes(ctx context.Context, r *membership.Handle, l *locator.Locator, opts Options) (*Nodes, error) {
	if opts.Direction != oneway.GateToNode && opts.Direction != oneway.NodeToNode {
		return nil, ErrIllegalRequest
	}
	n := &Nodes{}
	if err := n.open(ctx, "node", r, l, opts, l.ObserveNode); err != nil {
		return nil, err
	}
	return n, nil
}

func (n *Nodes) HasNode(id string) bool { return n.current.Load().byID[id] != nil }

func (n *Nodes) LocateNode(ctx context.Context, uid int64, service string) (string, error) {
	return n.locate(ctx, uid, service, nil)
}

func (n *Nodes) locate(ctx context.Context, uid int64, service string, available func(string) bool) (string, error) {
	id, err := n.locations.RouteNode(ctx, uid, service, available)
	if err == nil && id == "" {
		return "", ErrNotFoundUserLocation
	}
	return id, err
}

// endpoint 只为 Gate 上行解析目标。有状态路由可因旧端点消失重查一次。
// 重查使用最新路由，禁止改写权威归属。无状态沿用当前随机分派，优先工作节点。
func (n *Nodes) endpoint(ctx context.Context, uid int64, routeID int32) (*oneway.Target, error) {
	r := n.current.Load().routes[routeID]
	if r == nil {
		return nil, ErrNotFoundRoute
	}
	if r.Internal || uid == 0 && (r.Stateful || r.Authorized) {
		return nil, ErrIllegalRequest
	}
	if !r.Stateful {
		candidates := r.work
		if len(candidates) == 0 {
			candidates = r.busy
		}
		if len(candidates) == 0 {
			return nil, ErrNotFoundEndpoint
		}
		return candidates[rand.IntN(len(candidates))], nil
	}
	id, err := n.locate(ctx, uid, r.service, func(id string) bool { return r.byID[id] != nil })
	if err != nil {
		return nil, err
	}
	// Redis 查询期间可能刚好收到新成员。原路由的权限和服务不能跨快照套用。
	current := n.current.Load().routes[routeID]
	if current == nil {
		return nil, ErrNotFoundRoute
	}
	target := current.byID[id]
	if target == nil || current.service != r.service || current.Route != r.Route {
		return nil, ErrNotFoundEndpoint
	}
	return target, nil
}

// Deliver 接管 Gate 已编码的客户端帧。未绑定也明确返回定位结果，由 Gate 决定是否丢弃。
func (n *Nodes) Deliver(ctx context.Context, cid, uid int64, routeID int32, body *buffer.Buffer) error {
	target, err := n.endpoint(ctx, uid, routeID)
	if err != nil {
		if body != nil {
			body.Release()
		}
		return err
	}
	return target.Send(ctx, oneway.Frame{Cmd: oneway.Uplink, CID: cid, UID: uid, Body: body})
}

// Tell 接管内部消息正文，只投递给指定实例，不按路由重新选址。
func (n *Nodes) Tell(ctx context.Context, nid string, uid int64, route, seq int32, body *buffer.Buffer) error {
	target := n.current.Load().byID[nid]
	if target == nil {
		if body != nil {
			body.Release()
		}
		return n.submitted(ErrNotFoundEndpoint)
	}
	return n.submitted(target.Send(ctx, oneway.Frame{Cmd: oneway.Tell, Target: uid, Route: route, Seq: seq, Body: body}))
}

// Trigger 只逐个提交本地队列，单个目标拒绝不影响其他订阅者。
func (n *Nodes) Trigger(ctx context.Context, event oneway.Event, cid, uid int64) error {
	targets := n.current.Load().events[int(event)]
	if len(targets) == 0 {
		return ErrNotFoundEvent
	}
	f := oneway.Frame{Cmd: oneway.Trigger, Event: event, CID: cid, UID: uid}
	var failures []error
	for _, target := range targets {
		if err := n.submitted(target.Send(ctx, f)); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
