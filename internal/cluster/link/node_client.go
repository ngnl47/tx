package link

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/log"
)

// Nodes 供 Gate 投递上行和连接事件，或供 Node 定向投递内部消息。
type Nodes struct {
	peers
	kind         drpc.Kind
	self         string
	bindingDelta func(int)
	shards       [256]shard
}

type key struct {
	uid     int64
	service string
}

type shard struct {
	sync.RWMutex
	owners   map[key]string
	released bool
}

// OpenNodes 的 bindingDelta 仅用于本 Node 的关闭等待，在分片内同步增减，不得回调 Link。
func OpenNodes(ctx context.Context, r *registry.Registry, l *locator.Locator, opts drpc.ClientOptions, bindingDelta func(int)) (*Nodes, error) {
	n := &Nodes{kind: opts.Kind, self: opts.ID, bindingDelta: bindingDelta}
	for i := range n.shards {
		n.shards[i].owners = make(map[key]string)
	}
	if err := n.open(ctx, "node", r, l, opts, n.changed); err != nil {
		return nil, err
	}
	return n, nil
}

func (n *Nodes) HasNode(id string) bool { return n.current.Load().byID[id] != "" }

func (n *Nodes) shard(uid int64) *shard { return &n.shards[uint8(uid)] }

func (n *Nodes) changed(e *locator.Event) {
	k := key{e.UID, e.InsName}
	switch e.Type {
	case locator.BindNode:
		n.update(k, e.InsID, false)
	case locator.UnbindNode:
		n.remove(k, e.InsID)
	}
}

// 查询只填充空位，不能用较早的读结果覆盖已经到达的新归属。
func (n *Nodes) update(k key, id string, ifEmpty bool) string {
	s := n.shard(k.uid)
	s.Lock()
	defer s.Unlock()
	old := s.owners[k]
	if old == id || ifEmpty && old != "" {
		return old
	}
	s.owners[k] = id
	if !s.released && n.bindingDelta != nil {
		if old == n.self {
			n.bindingDelta(-1)
		}
		if id == n.self {
			n.bindingDelta(1)
		}
	}
	return id
}

func (n *Nodes) remove(k key, id string) {
	s := n.shard(k.uid)
	s.Lock()
	defer s.Unlock()
	if old, ok := s.owners[k]; ok && old == id {
		delete(s.owners, k)
		if !s.released && n.bindingDelta != nil && id == n.self {
			n.bindingDelta(-1)
		}
	}
}

// ReleaseNodeBindings 只释放本地关闭等待，缓存仍可服务已接纳工作。后续事件不再调整计数。
func (n *Nodes) ReleaseNodeBindings() {
	for i := range n.shards {
		s := &n.shards[i]
		s.Lock()
		if !s.released && n.bindingDelta != nil {
			s.released = true
			for _, id := range s.owners {
				if id == n.self {
					n.bindingDelta(-1)
				}
			}
		}
		s.Unlock()
	}
}

func (n *Nodes) LocateNode(ctx context.Context, uid int64, service string) (string, error) {
	k := key{uid, service}
	s := n.shard(uid)
	s.RLock()
	id := s.owners[k]
	s.RUnlock()
	if id != "" {
		return id, nil
	}
	id, err := n.locations.LocateNode(ctx, uid, service)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", ErrNotFoundUserLocation
	}
	return n.update(k, id, true), nil
}

// BindNode 用于已确定宿主的显式绑定。首次选择由上层经 Locator.BindNodeIfAbsent 竞争。
func (n *Nodes) BindNode(ctx context.Context, uid int64, service, id string) error {
	if err := n.locations.BindNode(ctx, uid, service, id); err != nil {
		return err
	}
	n.update(key{uid, service}, id, false)
	return nil
}

func (n *Nodes) UnbindNode(ctx context.Context, uid int64, service, id string) error {
	if err := n.locations.UnbindNode(ctx, uid, service, id); err != nil {
		return err
	}
	n.remove(key{uid, service}, id)
	return nil
}

// endpoint 在发送前解析目标。仅 Gate 的有状态路由可因旧端点消失重查一次。
// 重查使用最新路由，禁止改写权威归属。无状态沿用当前随机分派，优先工作节点。
func (n *Nodes) endpoint(ctx context.Context, uid int64, routeID int32) (string, error) {
	r := n.current.Load().routes[routeID]
	if r == nil {
		return "", ErrNotFoundRoute
	}
	if uid == 0 && (r.Stateful || r.Authorized) || n.kind == drpc.Gate && r.Internal {
		return "", ErrIllegalRequest
	}
	if !r.Stateful {
		candidates := r.work
		if len(candidates) == 0 {
			candidates = r.busy
		}
		if len(candidates) == 0 {
			return "", ErrNotFoundEndpoint
		}
		return candidates[rand.IntN(len(candidates))], nil
	}
	id, err := n.LocateNode(ctx, uid, r.service)
	if err != nil {
		return "", err
	}
	if addr := r.byID[id]; addr != "" {
		return addr, nil
	}
	if n.kind != drpc.Gate {
		return "", ErrNotFoundEndpoint
	}
	n.remove(key{uid, r.service}, id)
	id, err = n.LocateNode(ctx, uid, r.service)
	if err != nil {
		return "", err
	}
	// Redis 查询期间可能刚好收到新成员。原路由的权限和服务不能跨快照套用。
	current := n.current.Load().routes[routeID]
	if current == nil {
		return "", ErrNotFoundRoute
	}
	if current.service != r.service || current.Route != r.Route || current.byID[id] == "" {
		return "", ErrNotFoundEndpoint
	}
	return current.byID[id], nil
}

// Deliver 接管已编码的客户端帧。Gate 按路由寻址，Node 可指定 NID。入队成功只代表本地接纳。
func (n *Nodes) Deliver(ctx context.Context, nid string, cid, uid int64, routeID int32, body *buffer.Buffer) error {
	var c *drpc.Client
	var err error
	if nid == "" {
		addr, e := n.endpoint(ctx, uid, routeID)
		if e != nil {
			body.Release()
			// 沿用原生上行对未绑定用户的丢弃语义。
			if errors.Is(e, ErrNotFoundUserLocation) {
				return nil
			}
			return e
		}
		c, err = n.pool.Get(ctx, addr)
	} else if n.kind == drpc.Gate {
		err = ErrIllegalRequest
	} else {
		c, err = n.client(ctx, nid)
	}
	if err != nil {
		body.Release()
		return err
	}
	return c.Deliver(ctx, cid, uid, body)
}

// Trigger 等待每个订阅者的本地发送尝试。单个目标失败不取消其余目标。
func (n *Nodes) Trigger(ctx context.Context, event drpc.Event, cid, uid int64) error {
	targets, ok := n.current.Load().events[int(event)]
	if !ok {
		return ErrNotFoundEvent
	}
	var wg sync.WaitGroup
	for id, addr := range targets {
		wg.Go(func() {
			c, err := n.pool.Get(ctx, addr)
			if err == nil {
				err = c.Trigger(ctx, event, cid, uid)
			}
			if err != nil {
				log.WarnContext(ctx, "投递连接事件失败", "nid", id, "event", event, "err", err)
			}
		})
	}
	wg.Wait()
	return nil
}
