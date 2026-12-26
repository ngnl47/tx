package locator

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/maypok86/otter/v2"
)

// 只缓存路由提示。普通归属按写入过期，端点缺席且已向 Redis 核验时缩短有效期，
// 让同一连接的连续上行不逐包重查，漏收换绑通知也能很快恢复。
const (
	routeCapacity      = 32768
	routeTTL           = time.Minute
	missingEndpointTTL = time.Second
)

type routeKey struct {
	uid     int64
	service string
}

type nodeRoute struct {
	id              string
	missingEndpoint bool
}

// 绑定只排除其他实例，条件解绑只排除该旧主。观察结果不直接充当路由。
type routeChange struct {
	owner   string
	removed string
}

func (c routeChange) conflicts(id string) bool {
	return c.owner != "" && c.owner != id || c.removed != "" && (c.removed == id || id == "")
}

// 确认 B 蕴含不再属于 A，与清理 A 的先后无关。不同的排除条件不累积，交给重查。
func (c routeChange) merge(next routeChange) (routeChange, bool) {
	if c.owner != "" {
		return c, !next.conflicts(c.owner)
	}
	if next.owner != "" {
		return next, !c.conflicts(next.owner)
	}
	return next, c.removed == "" || c.removed == next.removed
}

type routeRead struct {
	done     chan struct{}
	observed routeChange
	id       string
	err      error
}

// 查询中的键独立于容量淘汰。只在登记、提交与失效时持锁，热读和 Redis I/O 均不持锁。
type nodeRoutes struct {
	entries *otter.Cache[routeKey, nodeRoute]
	mu      sync.Mutex
	loading map[routeKey]*routeRead
}

func newNodeRoutes(capacity int, clock otter.Clock) *nodeRoutes {
	return &nodeRoutes{
		entries: otter.Must(&otter.Options[routeKey, nodeRoute]{
			MaximumSize: capacity,
			Clock:       clock,
			ExpiryCalculator: otter.ExpiryWritingFunc(func(e otter.Entry[routeKey, nodeRoute]) time.Duration {
				if e.Value.missingEndpoint {
					return missingEndpointTTL
				}
				return routeTTL
			}),
		}),
		loading: make(map[routeKey]*routeRead),
	}
}

var errRouteChanged = errors.New("locator: 查询期间归属连续变化")

// RouteNode 供普通路由使用，首次分配与冷激活仍通过 LocateNode 查权威归属。
// Gate 可提供当前路由的端点判断以触发一次发送前重查。最终可投递性由调用方核对。
func (l *Locator) RouteNode(ctx context.Context, uid int64, service string, available func(string) bool) (string, error) {
	r := l.routes.Load()
	if r == nil {
		l.mu.Lock()
		if r = l.routes.Load(); r == nil && l.ctx.Err() == nil {
			r = newNodeRoutes(routeCapacity, nil)
			l.routes.Store(r)
		}
		l.mu.Unlock()
	}
	k := routeKey{uid, service}
	for range 2 {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := l.ctx.Err(); err != nil {
			return "", err
		}
		old, ok := r.entries.GetIfPresent(k)
		if ok && (available == nil || old.missingEndpoint || available(old.id)) {
			return old.id, nil
		}
		id, err := r.read(ctx, l, k, old, available)
		if err != errRouteChanged {
			return id, err
		}
	}
	return "", errRouteChanged
}

func (r *nodeRoutes) read(ctx context.Context, l *Locator, k routeKey, old nodeRoute, available func(string) bool) (string, error) {
	r.mu.Lock()
	if entry, ok := r.entries.GetEntryQuietly(k); ok && entry.Value != old {
		r.mu.Unlock()
		return entry.Value.id, nil
	}
	if f := r.loading[k]; f != nil {
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-l.ctx.Done():
			return "", l.ctx.Err()
		case <-f.done:
			// 首读者的取消不能代替本次调用的取消。
			if errors.Is(f.err, context.Canceled) || errors.Is(f.err, context.DeadlineExceeded) {
				return "", errRouteChanged
			}
			return f.id, f.err
		}
	}
	f := &routeRead{done: make(chan struct{})}
	r.loading[k] = f
	r.mu.Unlock()

	id, err := l.LocateNode(ctx, k.uid, k.service)
	missing := id != "" && available != nil && !available(id)
	r.mu.Lock()
	defer r.mu.Unlock()
	defer close(f.done)
	if r.loading[k] == f {
		delete(r.loading, k)
	} else {
		err = errRouteChanged
	}
	// 同一获胜者可能被多个首次绑定请求同时确认。仅拒绝与观察结果矛盾的旧值和空值。
	if err == nil && f.observed.conflicts(id) {
		err = errRouteChanged
	}
	if err != nil {
		f.err = err
		return "", err
	}
	f.id = id
	if id != "" {
		r.entries.Set(k, nodeRoute{id: id, missingEndpoint: missing})
	} else if old.id != "" {
		r.entries.Invalidate(k)
	}
	return id, nil
}

// ObserveNode 只失效已访问的归属，不用可能迟到的广播值填充缓存。
func (l *Locator) ObserveNode(e *Event) {
	k := routeKey{e.UID, e.InsName}
	switch e.Type {
	case BindNode:
		l.changeNode(k, routeChange{owner: e.InsID}, false)
	case UnbindNode:
		l.changeNode(k, routeChange{removed: e.InsID}, false)
	}
}

func (l *Locator) changeNode(k routeKey, change routeChange, overwrite bool) {
	r := l.routes.Load()
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if f := r.loading[k]; f != nil {
		// 显式改写或无法合并的通知使后来的读取脱离旧查询。
		if observed, ok := f.observed.merge(change); overwrite || !ok {
			delete(r.loading, k)
		} else {
			f.observed = observed
		}
	}
	if old, ok := r.entries.GetEntryQuietly(k); ok && change.conflicts(old.Value.id) {
		r.entries.Invalidate(k)
	}
}
