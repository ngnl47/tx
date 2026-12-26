package membership

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ngnl47/tx/log"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// ErrDirectoryUnavailable 表示当前快照失效，不能据此撤销已有目标。继续 Next 等待恢复。
var ErrDirectoryUnavailable = errors.New("registry: directory unavailable")

// 同服务只运行一条 Watch。目录锁保护订阅集合和快照，外部调用仅收到副本。
type group struct {
	r       *Handle
	name    string
	members map[string]*Member
	healthy bool
	// 未追上本实例发起的首次公布时，查询与新订阅首份快照走直读。
	revision, published int64
	ctx                 context.Context
	cancel              context.CancelFunc
	done                chan struct{}
	watchers            map[*Watcher]struct{}
}

type Watcher struct {
	borrowed *directoryWatch
	group    *group
	ready    chan struct{}
	stopped  chan struct{}
	// 仅供复用落后订阅时提交首份独立快照。原组继续消费自身的增量。
	initial         []*Member
	initialRevision int64
}

// 受管订阅只保存通知位置，不重建缓存或另开 Watch。每个订阅由一个读者消费。
type directoryWatch struct {
	ctx     context.Context
	stop    context.CancelFunc
	source  MemberSource
	kind    string
	changed <-chan struct{}
}

func (w *directoryWatch) next() ([]*Member, error) {
	if w.changed != nil {
		select {
		case <-w.ctx.Done():
			return nil, ErrWatcherStopped
		case <-w.changed:
		}
	}
	if w.ctx.Err() != nil {
		return nil, ErrWatcherStopped
	}
	// 先订下一次变化，避免查询与等待之间的更新丢失。
	w.changed = w.source.Changes()
	return w.source.Members(w.kind)
}

// 持有目录锁时检查。独立登记按组记录已提交的修订。
func (g *group) caughtUp() bool {
	return g.revision >= g.published
}

// Watch 的 ctx 限制首份快照读取。返回后的寿命由 Stop 或 Handle.Close 控制。
func (r *Handle) Watch(ctx context.Context, name string) (*Watcher, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	if r.ctx.Err() != nil {
		r.mu.Unlock()
		return nil, ErrWatcherStopped
	}
	if r.Shared() {
		r.mu.Unlock()
		life, stop := context.WithCancel(r.ctx)
		return &Watcher{borrowed: &directoryWatch{ctx: life, stop: stop, source: r.directory.source, kind: name}}, nil
	}
	if g := r.groups[name]; g != nil && g.caughtUp() {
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
		w := g.fork()
		if rev > g.revision {
			w.initial = slices.Collect(maps.Values(members))
			w.initialRevision = rev
		}
		return w, nil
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
func (w *Watcher) Next() ([]*Member, error) {
	if w.borrowed != nil {
		return w.borrowed.next()
	}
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
	if !g.healthy {
		// 同修订恢复时也必须收到一次有效快照。
		w.initial = nil
		w.initialRevision = 0
		return nil, ErrDirectoryUnavailable
	}
	initial := w.initial
	w.initial = nil
	if g.revision < w.initialRevision {
		return initial, nil
	}
	return g.snapshot(), nil
}

func (w *Watcher) Stop() error {
	if w.borrowed != nil {
		w.borrowed.stop()
		return nil
	}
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

func (g *group) snapshot() []*Member {
	list := make([]*Member, 0, len(g.members))
	for _, m := range g.members {
		list = append(list, m.Clone())
	}
	return list
}

// Clone 使调用方取得的通信声明与目录内部快照互不影响。
func (m *Member) Clone() *Member {
	item := *m
	item.Listeners = maps.Clone(m.Listeners)
	item.Events = slices.Clone(m.Events)
	item.Routes = slices.Clone(m.Routes)
	item.Metadata = maps.Clone(m.Metadata)
	return &item
}

func (g *group) notify() {
	for w := range g.watchers {
		if g.healthy && g.revision <= w.initialRevision {
			continue
		}
		select {
		case w.ready <- struct{}{}:
		default:
		}
	}
}

// invalidate 仅在订阅中断或对账失败时通知。正常定期对账不暂停发送。
// 恢复时会重新读取完整目录，即使修订未变也必须唤醒曾失效的订阅者。
func (g *group) invalidate() {
	g.r.mu.Lock()
	defer g.r.mu.Unlock()
	if !g.healthy {
		return
	}
	g.healthy = false
	g.notify()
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
		if !periodic {
			g.invalidate()
		}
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
				g.invalidate()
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
			changed := false
			for _, ev := range res.Events {
				g.revision = ev.Kv.ModRevision
				var m Member
				if ev.Type == clientv3.EventTypePut {
					if err := json.Unmarshal(ev.Kv.Value, &m); err != nil {
						g.r.mu.Unlock()
						log.Warn("invalid etcd member", "service", g.name, "err", err)
						return false
					}
					g.members[m.ID] = &m
					changed = true
					continue
				}
				id := strings.TrimPrefix(string(ev.Kv.Key), prefix)
				if _, ok := g.members[id]; ok {
					delete(g.members, id)
					changed = true
				}
			}
			if changed {
				g.notify()
			}
			g.r.mu.Unlock()
		}
	}
}
