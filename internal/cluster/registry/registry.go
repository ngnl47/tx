// Package registry 管理 etcd 服务成员、租约和成员快照。
// 来源为 Due registry 和 registry/etcd，许可见 tx/third_party/due/LICENSE。
package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// ServiceInstance 和 Route 沿用原登记值的字段与 JSON 名称。
type ServiceInstance struct {
	ID       string            `json:"id,omitempty"`
	Name     string            `json:"name,omitempty"`
	Kind     string            `json:"kind,omitempty"`
	Alias    string            `json:"alias,omitempty"`
	State    string            `json:"state,omitempty"`
	Events   []int             `json:"events,omitempty"`
	Routes   []Route           `json:"routes,omitempty"`
	Services []string          `json:"services,omitempty"`
	Endpoint string            `json:"endpoint,omitempty"`
	Weight   int               `json:"weight,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type Route struct {
	ID         int32 `json:"i,omitempty"`
	Internal   bool  `json:"n,omitempty"`
	Stateful   bool  `json:"s,omitempty"`
	Authorized bool  `json:"a,omitempty"`
}

const (
	minRetryDelay  = 100 * time.Millisecond
	maxRetryDelay  = 10 * time.Second
	stableDuration = 30 * time.Second
	resyncInterval = 5 * time.Minute
)

var ErrWatcherStopped = errors.New("watcher stopped")

// Registry 的成员租约和观察任务由本实例持有，与进程发现使用的客户端分开。
type Registry struct {
	client            *clientv3.Client
	namespace         string
	timeout, leaseTTL time.Duration
	owned             bool
	ctx               context.Context
	cancel            context.CancelFunc

	mu            sync.RWMutex
	registrations map[string]*registrar
	groups        map[string]*group
	wg            sync.WaitGroup
}

// Open 创建独立的成员登记客户端。关闭前由成员所有者逐个注销并处理结果。
func Open(endpoints []string, namespace string) (*Registry, error) {
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	r := newRegistry(client, namespace)
	r.owned = true
	return r, nil
}

func newRegistry(client *clientv3.Client, namespace string) *Registry {
	ctx, cancel := context.WithCancel(context.Background())
	return &Registry{
		client: client, namespace: namespace, timeout: 3 * time.Second, leaseTTL: 15 * time.Second,
		ctx: ctx, cancel: cancel,
		registrations: make(map[string]*registrar), groups: make(map[string]*group),
	}
}

func (r *Registry) prefix(name string) string { return "/" + r.namespace + "/" + name + "/" }

func (r *Registry) Register(ctx context.Context, ins *ServiceInstance) error {
	data, err := json.Marshal(ins)
	if err != nil {
		return err
	}
	reg := r.registrar(r.prefix(ins.Name) + ins.ID)
	if reg == nil {
		return context.Canceled
	}
	return reg.register(ctx, string(data))
}

func (r *Registry) registrar(key string) *registrar {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return nil
	}
	reg := r.registrations[key]
	if reg == nil || reg.life.Err() != nil {
		life, retire := context.WithCancel(r.ctx)
		reg = &registrar{registry: r, key: key, lease: clientv3.NewLease(r.client), life: life, retire: retire}
		r.registrations[key] = reg
	}
	return reg
}

// Deregister 只注销本实例创建的登记。删除和撤销租约任一路确认即可。
func (r *Registry) Deregister(ctx context.Context, ins *ServiceInstance) error {
	key := r.prefix(ins.Name) + ins.ID
	r.mu.Lock()
	reg := r.registrations[key]
	r.mu.Unlock()
	if reg == nil {
		return nil
	}
	if err := reg.stop(ctx, true); err != nil {
		// 已停续租，但尚未确认权威记录消失。保留原登记供下次排水继续。
		return fmt.Errorf("registry: 未确认成员 %s 已注销: %w", key, err)
	}
	r.mu.Lock()
	if r.registrations[key] == reg {
		delete(r.registrations, key)
	}
	r.mu.Unlock()
	return nil
}

// Services 优先使用已追上本次公布的 Watch 快照，重建或尚未追上时直读 etcd。
func (r *Registry) Services(ctx context.Context, name string) ([]*ServiceInstance, error) {
	r.mu.RLock()
	if r.ctx.Err() != nil {
		r.mu.RUnlock()
		return nil, context.Canceled
	}
	g := r.groups[name]
	if g != nil && g.healthy && g.revision >= g.published {
		defer r.mu.RUnlock()
		return g.snapshot(), nil
	}
	r.mu.RUnlock()
	members, _, err := r.load(ctx, name)
	if err != nil {
		return nil, err
	}
	result := make([]*ServiceInstance, 0, len(members))
	for _, m := range members {
		result = append(result, m)
	}
	return result, nil
}

func (r *Registry) load(ctx context.Context, name string) (map[string]*ServiceInstance, int64, error) {
	res, err := r.client.Get(ctx, r.prefix(name), clientv3.WithPrefix())
	if err != nil {
		return nil, 0, err
	}
	members := make(map[string]*ServiceInstance, len(res.Kvs))
	for _, kv := range res.Kvs {
		var m ServiceInstance
		if err = json.Unmarshal(kv.Value, &m); err != nil {
			return nil, 0, err
		}
		members[m.ID] = &m
	}
	return members, res.Header.Revision, nil
}

// Close 等待观察与续租结束。未显式注销的成员沿用原租约清理路径。
func (r *Registry) Close() error {
	r.mu.Lock()
	r.cancel()
	regs := maps.Clone(r.registrations)
	clear(r.registrations)
	clear(r.groups)
	r.mu.Unlock()
	var err error
	for _, reg := range regs {
		err = errors.Join(err, reg.stop(context.Background(), false))
	}
	r.wg.Wait()
	if r.owned {
		err = errors.Join(err, r.client.Close())
	}
	return err
}
