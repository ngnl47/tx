// Package link 按服务成员和 UID 归属选择通信目标，持有观察者和 DRPC 连接池。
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
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/log"
)

var (
	ErrNotFoundEndpoint     = errors.New("link: endpoint not found")
	ErrNotFoundUserLocation = errors.New("link: user location not found")
	ErrNotFoundRoute        = errors.New("link: route not found")
	ErrNotFoundEvent        = errors.New("link: event not found")
	ErrIllegalRequest       = errors.New("link: illegal request")
)

// ClientOptions 提供 Gate 和 Node 共用的现行连接参数。接入方可按部署覆盖连接数。
func ClientOptions(kind drpc.Kind, id string, release bool) drpc.ClientOptions {
	o := drpc.ClientOptions{
		ID: id, Kind: kind, ConnNum: 5,
		CallTimeout: 3 * time.Second, DialTimeout: 3 * time.Second, DialRetryTimes: 3,
		QueueOptions: drpc.QueueOptions{WriteQueueSize: 4096},
	}
	if release {
		o.FaultRecoveryTime = 5 * time.Second
	}
	return o
}

type peers struct {
	pool      *drpc.Pool
	locations *locator.Locator
	members   *registry.Watcher
	changes   *locator.Watcher
	current   atomic.Pointer[table]
	wg        sync.WaitGroup
	once      sync.Once
}

// 启动时同步装入首份名单。注册中心与定位器由宿主借出，只释放自己的订阅。
func (p *peers) open(ctx context.Context, name string, r *registry.Registry, l *locator.Locator, opts drpc.ClientOptions, apply func(*locator.Event)) error {
	if r == nil || l == nil || opts.ID == "" || opts.ConnNum < 1 {
		return transport.ErrInvalidArgument
	}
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
	setup, cancel = context.WithTimeout(ctx, 3*time.Second)
	changes, err := l.Watch(setup, name)
	cancel()
	if err != nil {
		members.Stop()
		return err
	}
	p.members, p.changes, p.locations = members, changes, l
	p.pool = drpc.NewPool(opts)
	p.current.Store(snapshot(initial))
	p.wg.Go(func() {
		for {
			batch, err := members.Next()
			if err != nil {
				return
			}
			p.current.Store(snapshot(batch))
		}
	})
	p.wg.Go(func() {
		for {
			batch, err := changes.Next()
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

// Close 中止建连与发送，解除两个阻塞的 Next，等待本 Link 的后台任务退出。
// 调用者须先关闭业务准入。不会注销成员、解绑 UID 或确认正常退出。
func (p *peers) Close() error {
	p.once.Do(func() {
		p.pool.Close()
		p.changes.Stop()
		p.members.Stop()
		p.wg.Wait()
	})
	return nil
}

func (p *peers) client(ctx context.Context, id string) (*drpc.Client, error) {
	addr := p.current.Load().byID[id]
	if addr == "" {
		return nil, ErrNotFoundEndpoint
	}
	return p.pool.Get(ctx, addr)
}

func (p *peers) GetState(ctx context.Context, id string) (drpc.State, error) {
	c, err := p.client(ctx, id)
	if err != nil {
		return drpc.Shut, err
	}
	return c.GetState(ctx)
}

func (p *peers) SetState(ctx context.Context, id string, state drpc.State) error {
	c, err := p.client(ctx, id)
	if err != nil {
		return err
	}
	return c.SetState(ctx, state)
}

// 单次发布同一修订的路由、订阅和地址。定向访问与无状态分配使用不同的候选范围。
type table struct {
	byID   map[string]string
	routes map[int32]*route
	events map[int]map[string]string
}

type route struct {
	registry.Route
	service    string
	byID       map[string]string
	work, busy []string
}

func snapshot(members []*registry.ServiceInstance) *table {
	t := &table{byID: make(map[string]string, len(members)), routes: make(map[int32]*route), events: make(map[int]map[string]string)}
	for _, m := range members {
		ep, err := url.Parse(m.Endpoint)
		if err != nil || ep.Scheme != "drpc" || ep.Hostname() == "" || ep.Port() == "" {
			log.Error("无效的 DRPC 成员地址", "id", m.ID, "endpoint", m.Endpoint)
			continue
		}
		t.byID[m.ID] = ep.Host
		for _, spec := range m.Routes {
			r := t.routes[spec.ID]
			if r == nil {
				r = &route{Route: spec, service: m.Alias, byID: make(map[string]string)}
				t.routes[spec.ID] = r
			}
			switch m.State {
			case "work":
				r.work = append(r.work, ep.Host)
			case "busy":
				r.busy = append(r.busy, ep.Host)
			case "hang":
			default:
				continue
			}
			r.byID[m.ID] = ep.Host
		}
		for _, event := range m.Events {
			if t.events[event] == nil {
				t.events[event] = make(map[string]string)
			}
			if m.State != "shut" {
				t.events[event][m.ID] = ep.Host
			}
		}
	}
	return t
}
