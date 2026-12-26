// Package membership 为 Discovery 提供按实例借用的成员能力和独立宿主登记。
// 来源为 Due registry 和 registry/etcd，许可见 tx/third_party/due/LICENSE。
package membership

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

// Member 描述实例的通信能力。联合登记中的 endpoint、services 由 Discovery 使用。
type Member struct {
	// Listeners 仅供启动时解析按用途声明的动态端口，不能直接作为公开地址。
	Listeners  map[string]string `json:"-"`
	ID         string            `json:"id,omitempty"`
	Name       string            `json:"name,omitempty"`
	Kind       string            `json:"kind,omitempty"`
	Alias      string            `json:"alias,omitempty"`
	State      string            `json:"state,omitempty"`
	EntityHost bool              `json:"entityHost,omitempty"`
	Events     []int             `json:"events,omitempty"`
	Routes     []Route           `json:"routes,omitempty"`
	Endpoint   string            `json:"oneway,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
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

// Handle 持有通信目录的观察任务。独立部署时自管租约，联合登记时只借用目录和状态更新能力。
type Handle struct {
	client            *clientv3.Client
	namespace         string
	directory         *managed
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
func Open(endpoints []string, namespace string) (*Handle, error) {
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	r := newHandle(client, namespace)
	r.owned = true
	return r, nil
}

func newHandle(client *clientv3.Client, namespace string) *Handle {
	ctx, cancel := context.WithCancel(context.Background())
	return &Handle{
		client: client, namespace: namespace, timeout: 3 * time.Second, leaseTTL: 15 * time.Second,
		ctx: ctx, cancel: cancel,
		registrations: make(map[string]*registrar), groups: make(map[string]*group),
	}
}

func (r *Handle) prefix(name string) string {
	return "/" + r.namespace + "/" + name + "/"
}

func (r *Handle) Register(ctx context.Context, ins *Member) error {
	if r.Shared() {
		return r.updateState(ctx, ins)
	}
	reg := r.registrar(r.prefix(ins.Name) + ins.ID)
	if reg == nil {
		return context.Canceled
	}
	return reg.register(ctx, ins)
}

func (r *Handle) registrar(key string) *registrar {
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

// Deregister 只注销本实例的登记。受管登记只能通过发现租约统一撤销。
func (r *Handle) Deregister(ctx context.Context, ins *Member) error {
	if r.Shared() {
		return errors.New("registry: 受管登记只能由宿主撤销租约")
	}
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

// EntityTargets 在受管实例中只借用已就绪的宿主目录；独立宿主使用自己的成员组。
func (r *Handle) EntityTargets(ctx context.Context, service, owner string) ([]*Member, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if r.Shared() {
		return r.directory.source.EntityTargets(ctx, service, owner)
	}
	return r.Services(ctx, "node")
}

// Services 在受管实例中只读宿主目录。独立运行时优先使用已追上本次公布的 Watch 快照。
func (r *Handle) Services(ctx context.Context, name string) ([]*Member, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if r.Shared() {
		return r.directory.source.Members(name)
	}
	r.mu.RLock()
	g := r.groups[name]
	if g != nil && g.healthy && g.caughtUp() {
		defer r.mu.RUnlock()
		return g.snapshot(), nil
	}
	r.mu.RUnlock()
	members, _, err := r.load(ctx, name)
	if err != nil {
		return nil, err
	}
	result := make([]*Member, 0, len(members))
	for _, m := range members {
		result = append(result, m)
	}
	return result, nil
}

func (r *Handle) load(ctx context.Context, name string) (map[string]*Member, int64, error) {
	res, err := r.client.Get(ctx, r.prefix(name), clientv3.WithPrefix())
	if err != nil {
		return nil, 0, err
	}
	members := make(map[string]*Member, len(res.Kvs))
	for _, kv := range res.Kvs {
		var m Member
		if err = json.Unmarshal(kv.Value, &m); err != nil {
			return nil, 0, err
		}
		members[m.ID] = &m
	}
	return members, res.Header.Revision, nil
}

// Close 等待观察与续租结束。未显式注销的成员沿用原租约清理路径。
func (r *Handle) Close() error {
	r.cancel()
	r.mu.Lock()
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
