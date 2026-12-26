// Package link 按服务成员和 UID 归属选择通信目标，持有成员订阅和本方向的单向发送器。
// 来源为 Due internal/link、internal/dispatcher，许可见 tx/third_party/due/LICENSE。
package link

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/log"
)

var (
	ErrNotFoundEndpoint     = errors.New("link: endpoint not found")
	ErrNotFoundUserLocation = errors.New("link: user location not found")
	ErrNotFoundRoute        = errors.New("link: route not found")
	ErrNotFoundEvent        = errors.New("link: event not found")
	ErrIllegalRequest       = errors.New("link: illegal request")
)

// Options 由本实例按投递方向装配。Codec 与观测出口均由调用方持有。
type Options struct {
	ID          string
	Direction   oneway.Direction
	Codec       *packet.Codec
	Connections int
	OnFailure   func(string)
}

type peers struct {
	sender    *oneway.Sender
	locations *locator.Locator
	members   *membership.Watcher
	changes   *locator.Watcher
	current   atomic.Pointer[table]
	wg        sync.WaitGroup
	once      sync.Once
}

// 启动时同步装入首份名单。注册中心与定位器由宿主借出，只释放自己的订阅。
func (p *peers) open(ctx context.Context, name string, r *membership.Handle, l *locator.Locator, opts Options, apply func(*locator.Event)) error {
	if r == nil || l == nil && apply != nil {
		return transport.ErrInvalidArgument
	}
	sender, err := oneway.NewSender(opts.ID, opts.Direction, opts.Codec, opts.Connections)
	if err != nil {
		return err
	}
	sender.OnFailure = opts.OnFailure
	setup, cancel := context.WithTimeout(ctx, 3*time.Second)
	members, err := r.Watch(setup, name)
	cancel()
	if err != nil {
		return err
	}
	initial, err := members.Next()
	if err != nil {
		members.Stop()
		return err
	}
	// 指定实例的 Tell 只读成员目录，不需要 UID 位置或 Redis 订阅。
	if apply != nil {
		setup, cancel = context.WithTimeout(ctx, 3*time.Second)
		p.changes, err = l.Watch(setup, name)
		cancel()
		if err != nil {
			members.Stop()
			return err
		}
	}
	p.members, p.locations = members, l
	p.sender = sender
	p.updateMembers(initial)
	p.wg.Go(func() {
		// 永久停止观察时封闭旧句柄，不能把临时失效误作有效空目录。
		defer sender.Close()
		for {
			batch, err := members.Next()
			if errors.Is(err, membership.ErrDirectoryUnavailable) {
				sender.Invalidate()
				continue
			}
			if err != nil {
				return
			}
			p.updateMembers(batch)
		}
	})
	if p.changes == nil {
		return nil
	}
	p.wg.Go(func() {
		for {
			batch, err := p.changes.Next()
			if err != nil {
				return
			}
			for _, e := range batch {
				apply(e)
			}
		}
	})
	return nil
}

// Close 解除已启动的订阅等待，等待本 Link 的后台任务、拨号与读写退出。
// 调用者须先关闭业务准入。不会注销成员、解绑 UID 或确认正常退出。
func (p *peers) Close() error {
	p.once.Do(func() {
		if p.changes != nil {
			p.changes.Stop()
		}
		p.members.Stop()
		p.wg.Wait()
	})
	return nil
}

// submitted 只统计本地未接纳的消息。已接纳后的丢弃和结果未知由发送器单独统计。
func (p *peers) submitted(err error) error {
	if err != nil && p.sender.OnFailure != nil {
		p.sender.OnFailure("send_rejected")
	}
	return err
}

// 单次发布同一修订的路由、订阅和目标。定向访问与无状态分配使用不同的候选范围。
type table struct {
	byID   map[string]*oneway.Target
	gates  []string // 新广播只选择可接纳的 Gate，原目标仍按 byID 定向。
	routes map[int32]*route
	events map[int][]*oneway.Target
}

type route struct {
	membership.Route
	service    string
	byID       map[string]*oneway.Target
	work, busy []*oneway.Target
}

// updateMembers 先退役旧目标，再原子发布同一版本的路由和订阅。
func (p *peers) updateMembers(members []*membership.Member) {
	addresses := make(map[string]string, len(members))
	for _, m := range members {
		ep, err := url.Parse(m.Endpoint)
		if err != nil || ep.Scheme != oneway.Scheme || ep.Hostname() == "" || ep.Port() == "" {
			log.Error("无效的单向通信成员地址", "id", m.ID, "endpoint", m.Endpoint)
			continue
		}
		addresses[m.ID] = ep.Host
	}
	t := &table{byID: p.sender.Update(addresses), routes: make(map[int32]*route), events: make(map[int][]*oneway.Target)}
	for _, m := range members {
		target := t.byID[m.ID]
		if target == nil {
			continue
		}
		if m.Kind == "gate" && membership.AcceptsFanout(m.State) {
			t.gates = append(t.gates, m.ID)
		}
		for _, spec := range m.Routes {
			r := t.routes[spec.ID]
			if r == nil {
				r = &route{Route: spec, service: m.Alias, byID: make(map[string]*oneway.Target)}
				t.routes[spec.ID] = r
			}
			switch m.State {
			case membership.Work.String():
				r.work = append(r.work, target)
			case membership.Busy.String():
				r.busy = append(r.busy, target)
			case membership.Hang.String():
			default:
				continue
			}
			r.byID[m.ID] = target
		}
		for _, event := range m.Events {
			if m.State != membership.Shut.String() {
				t.events[event] = append(t.events[event], target)
			}
		}
	}
	p.current.Store(t)
}
