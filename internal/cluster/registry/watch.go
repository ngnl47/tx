package registry

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ngnl47/tx/log"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// 同服务只运行一条 Watch。目录锁保护订阅集合和快照，外部调用仅收到副本。
type group struct {
	r       *Registry
	name    string
	members map[string]*ServiceInstance
	healthy bool
	// 只用于本 Registry 发起的首次公布。未追上写入修订时，Services 沿用直读路径。
	revision, published int64
	ctx                 context.Context
	cancel              context.CancelFunc
	done                chan struct{}
	watchers            map[*Watcher]struct{}
}

type Watcher struct {
	group   *group
	ready   chan struct{}
	stopped chan struct{}
}

// Watch 的 ctx 限制首份快照读取。返回后的寿命由 Stop 或 Registry.Close 控制。
func (r *Registry) Watch(ctx context.Context, name string) (*Watcher, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	if r.ctx.Err() != nil {
		r.mu.Unlock()
		return nil, ErrWatcherStopped
	}
	if g := r.groups[name]; g != nil {
		defer r.mu.Unlock()
		return g.fork(), nil
	}
	r.mu.Unlock()
	members, rev, err := r.load(ctx, name)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return nil, ErrWatcherStopped
	}
	if g := r.groups[name]; g != nil {
		return g.fork(), nil
	}
	life, cancel := context.WithCancel(r.ctx)
	g := &group{
		r: r, name: name, ctx: life, cancel: cancel, done: make(chan struct{}),
		members: members, healthy: true, revision: rev, watchers: make(map[*Watcher]struct{}),
	}
	r.groups[name] = g
	r.wg.Go(func() { defer close(g.done); g.run(rev) })
	return g.fork(), nil
}

func (g *group) fork() *Watcher {
	w := &Watcher{group: g, ready: make(chan struct{}, 1), stopped: make(chan struct{})}
	g.watchers[w] = struct{}{}
	w.ready <- struct{}{}
	return w
}

// Next 首次立即给出当前快照，后续合并尚未消费的成员变化。
func (w *Watcher) Next() ([]*ServiceInstance, error) {
	g := w.group
	select {
	case <-w.stopped:
		return nil, ErrWatcherStopped
	case <-g.ctx.Done():
		return nil, ErrWatcherStopped
	case <-w.ready:
	}
	g.r.mu.Lock()
	defer g.r.mu.Unlock()
	if _, ok := g.watchers[w]; !ok || g.ctx.Err() != nil {
		return nil, ErrWatcherStopped
	}
	select {
	case <-w.ready:
	default:
	}
	return g.snapshot(), nil
}

func (w *Watcher) Stop() error {
	g := w.group
	g.r.mu.Lock()
	if _, ok := g.watchers[w]; !ok {
		g.r.mu.Unlock()
		return nil
	}
	delete(g.watchers, w)
	close(w.stopped)
	last := len(g.watchers) == 0
	if last {
		delete(g.r.groups, g.name)
		g.cancel()
	}
	g.r.mu.Unlock()
	if last {
		<-g.done
	}
	return nil
}

func (g *group) snapshot() []*ServiceInstance {
	list := make([]*ServiceInstance, 0, len(g.members))
	for _, m := range g.members {
		item := *m
		item.Events = slices.Clone(m.Events)
		item.Routes = slices.Clone(m.Routes)
		item.Services = slices.Clone(m.Services)
		item.Metadata = maps.Clone(m.Metadata)
		list = append(list, &item)
	}
	return list
}

func (g *group) notify() {
	for w := range g.watchers {
		select {
		case w.ready <- struct{}{}:
		default:
		}
	}
}

// 增量从快照的下一修订开始。断流、压缩或定期对账时先重取完整名单再接续。
func (g *group) run(rev int64) {
	delay := minRetryDelay
	for g.ctx.Err() == nil {
		started := time.Now()
		periodic := g.follow(rev)
		if g.ctx.Err() != nil {
			return
		}
		if time.Since(started) >= stableDuration {
			delay = minRetryDelay
		} else {
			delay = min(delay*2, maxRetryDelay)
		}
		g.r.mu.Lock()
		g.healthy = false
		g.r.mu.Unlock()
		for {
			if !periodic {
				select {
				case <-g.ctx.Done():
					return
				case <-time.After(delay):
				}
			}
			ctx, cancel := context.WithTimeout(g.ctx, g.r.timeout)
			members, current, err := g.r.load(ctx, g.name)
			cancel()
			if err != nil {
				if g.ctx.Err() != nil {
					return
				}
				log.Warn("etcd watch resync failed", "service", g.name, "err", err)
				periodic = false
				delay = min(2*delay, maxRetryDelay)
				continue
			}
			g.r.mu.Lock()
			g.members, g.healthy, g.revision = members, true, current
			g.notify()
			g.r.mu.Unlock()
			rev = current
			break
		}
	}
}

func (g *group) follow(rev int64) bool {
	ctx, cancel := context.WithCancel(g.ctx)
	defer cancel()
	prefix := g.r.prefix(g.name)
	ch := g.r.client.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1))
	timer := time.NewTimer(resyncInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		case res, ok := <-ch:
			if !ok {
				return false
			}
			if err := res.Err(); err != nil {
				if ctx.Err() == nil {
					log.Warn("etcd watch interrupted", "service", g.name, "err", err)
				}
				return false
			}
			g.r.mu.Lock()
			for _, ev := range res.Events {
				g.revision = ev.Kv.ModRevision
				if ev.Type == clientv3.EventTypeDelete {
					delete(g.members, strings.TrimPrefix(string(ev.Kv.Key), prefix))
					continue
				}
				var m ServiceInstance
				if err := json.Unmarshal(ev.Kv.Value, &m); err != nil {
					g.r.mu.Unlock()
					log.Warn("invalid etcd member", "service", g.name, "err", err)
					return false
				}
				g.members[m.ID] = &m
			}
			g.notify()
			g.r.mu.Unlock()
		}
	}
}
