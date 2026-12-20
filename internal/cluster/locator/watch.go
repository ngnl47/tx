package locator

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/ngnl47/tx/log"
	"github.com/redis/go-redis/v9"
)

var ErrWatcherStopped = errors.New("watcher stopped")

type group struct {
	owner    *Locator
	key      string
	channels []string
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	watchers map[*Watcher]struct{}
}

type Watcher struct {
	group  *group
	ctx    context.Context
	cancel context.CancelFunc
	events chan *Event
}

// Watch 按种类组合共享订阅。ctx 只限制建立过程，阻塞接收由组生命周期控制。
func (l *Locator) Watch(ctx context.Context, kinds ...string) (*Watcher, error) {
	if len(kinds) == 0 {
		return nil, errors.New("locator: missing instance kind")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	kinds = slices.Clone(kinds)
	slices.Sort(kinds)
	key := strings.Join(kinds, "&")
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ctx.Err() != nil {
		return nil, ErrWatcherStopped
	}
	g := l.groups[key]
	if g == nil {
		channels := make([]string, len(kinds))
		for i, kind := range kinds {
			channels[i] = l.channel(kind)
		}
		life, cancel := context.WithCancel(l.ctx)
		g = &group{
			owner: l, key: key, ctx: life, cancel: cancel, channels: channels,
			watchers: make(map[*Watcher]struct{}), done: make(chan struct{}),
		}
		sub, err := g.subscribe(ctx)
		if err != nil {
			cancel()
			return nil, err
		}
		l.groups[key] = g
		l.wg.Go(func() { g.run(sub) })
	}
	life, cancel := context.WithCancel(g.ctx)
	w := &Watcher{group: g, ctx: life, cancel: cancel, events: make(chan *Event, 1024)}
	g.watchers[w] = struct{}{}
	return w, nil
}

// Next 只接收本订阅建立后到达的变更，停止时无需依赖下一次业务发布。
func (w *Watcher) Next() ([]*Event, error) {
	select {
	case <-w.ctx.Done():
	case e := <-w.events:
		// 停止和积压事件可能同时就绪，选中事件时仍须确认当前订阅有效。
		if w.ctx.Err() == nil {
			return []*Event{e}, nil
		}
	}
	return nil, ErrWatcherStopped
}

func (w *Watcher) Stop() error {
	g := w.group
	l := g.owner
	l.mu.Lock()
	if _, ok := g.watchers[w]; !ok {
		l.mu.Unlock()
		return ErrWatcherStopped
	}
	delete(g.watchers, w)
	w.cancel()
	last := len(g.watchers) == 0
	if last {
		if l.groups[g.key] == g {
			delete(l.groups, g.key)
		}
		g.cancel()
	}
	l.mu.Unlock()
	if last {
		<-g.done
	}
	return nil
}

func (g *group) subscribe(ctx context.Context) (*redis.PubSub, error) {
	sub := g.owner.client.Subscribe(ctx)
	if err := sub.Subscribe(ctx, g.channels...); err != nil {
		_ = sub.Close()
		return nil, err
	}
	return sub, nil
}

// 每次替换订阅都重新挂接取消通知。仅取消 Context 无法保证唤醒阻塞中的 Receive。
func (g *group) receive(sub *redis.PubSub) error {
	closed := make(chan struct{})
	stop := context.AfterFunc(g.ctx, func() { _ = sub.Close(); close(closed) })
	defer func() {
		if stop() {
			_ = sub.Close()
		} else {
			<-closed
		}
	}()
	for {
		msg, err := sub.Receive(g.ctx)
		if err != nil {
			return err
		}
		if m, ok := msg.(*redis.Message); ok {
			var e Event
			if err := json.Unmarshal([]byte(m.Payload), &e); err != nil {
				log.Error("invalid location event", "err", err)
				continue
			}
			g.notify(&e)
		}
	}
}

func (g *group) run(sub *redis.PubSub) {
	defer close(g.done)
	defer func() {
		g.cancel()
		l := g.owner
		l.mu.Lock()
		if l.groups[g.key] == g {
			delete(l.groups, g.key)
		}
		l.mu.Unlock()
	}()
	for {
		err := g.receive(sub)
		if g.ctx.Err() != nil {
			return
		}
		log.Error("location subscription failed", "err", err)
		// 保持原有三次重订阅及 100、200、400 毫秒间隔。
		for attempt := range 3 {
			select {
			case <-g.ctx.Done():
				return
			case <-time.After(100 * time.Millisecond << attempt):
			}
			sub, err = g.subscribe(g.ctx)
			if err == nil {
				break
			}
			log.Warn("location resubscribe failed", "attempt", attempt+1, "err", err)
		}
		if err != nil {
			return
		}
	}
}

// 每个订阅者独立保存最近的 1024 个事件。慢消费者不阻塞同组其他观察者。
func (g *group) notify(e *Event) {
	g.owner.mu.Lock()
	defer g.owner.mu.Unlock()
	for w := range g.watchers {
		select {
		case w.events <- e:
			continue
		default:
		}
		select {
		case <-w.events:
		default:
		}
		w.events <- e
	}
}
