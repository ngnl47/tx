// Package discovery 管理实例登记、进程租约和成员目录。实体归属由 Locator 维护。
package discovery

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/ngnl47/tx/internal/discovery/membership"
)

var ErrInvalidInstance = errors.New("discovery: invalid instance")

type Status string

const (
	StatusStarting Status = "starting"
	StatusRunning  Status = "running"
	StatusDraining Status = "draining"
	StatusStopping Status = "stopping"
)

type Instance struct {
	// EntityHost 表示该实例声明提供实体承载能力，不依赖是否提供单向或 Unary 端点。
	EntityHost bool `json:"entityHost,omitempty"`
	// State 是通信端点的工作资格，独立于服务发现的生命周期。
	State     string            `json:"state,omitempty"`
	ProcessID string            `json:"processID,omitempty"`
	ID        string            `json:"id"`
	Services  []string          `json:"services"`
	Endpoint  string            `json:"endpoint"`
	Endpoints map[string]string `json:"endpoints,omitempty"`
	Version   string            `json:"version,omitempty"`
	Status    Status            `json:"status"`

	// 只读通信声明和实例快照一起更替。对外提供通信名单时再复制其中的集合。
	member *communication
}

// RouteInstance 是消息路由所需的只读实例视图。它刻意不携带 Services 切片和
// Endpoints 地址表，因而可以按值跨越高频路由边界且不产生防御性复制分配。
type RouteInstance struct {
	ID       string
	Endpoint string
	Version  string
	Status   Status
}

func (i Instance) Validate() error {
	if i.ID == "" || i.ID != strings.TrimSpace(i.ID) ||
		i.Endpoint != strings.TrimSpace(i.Endpoint) ||
		!i.Status.Valid() {
		return ErrInvalidInstance
	}
	if len(i.Services) == 0 {
		return ErrInvalidInstance
	}
	seen := make(map[string]struct{}, len(i.Services))
	for _, service := range i.Services {
		if service == "" || service != strings.TrimSpace(service) {
			return ErrInvalidInstance
		}
		if _, exists := seen[service]; exists {
			return ErrInvalidInstance
		}
		seen[service] = struct{}{}
	}
	return nil
}

func (s Status) Valid() bool {
	return s == StatusStarting || s == StatusRunning || s == StatusDraining || s == StatusStopping
}

type ServiceDirectory struct {
	// publish 仅用于 Runtime 单轮 Watch 的写入入口，不参与路由读取。
	publish func([]Instance, int64) error

	readyOnce sync.Once
	ready     chan struct{}

	mu        sync.RWMutex
	changed   chan struct{}
	available bool
	revision  int64
	byID      map[string]Instance
	byService map[string][]Instance
	next      map[string]uint64
}

// Directory 是路由器和应用模块使用的只读服务发现契约，快照替换仍由 discovery runtime 负责。
type Directory interface {
	NextInstance(service string) (Instance, bool)
	RunningInstances(service string) []Instance
	LookupInstance(id string) (Instance, bool)
}

// RouteDirectory 是内置目录提供的高频只读路由扩展。自定义 Directory 可以不实现，
// 调用方也可使用普通 LookupInstance 契约。
type RouteDirectory interface {
	LookupRouteInstance(id string) (RouteInstance, bool)
}

var _ Directory = (*ServiceDirectory)(nil)

func NewServiceDirectory() *ServiceDirectory {
	return &ServiceDirectory{
		ready:     make(chan struct{}),
		changed:   make(chan struct{}),
		byID:      make(map[string]Instance),
		byService: make(map[string][]Instance),
		next:      make(map[string]uint64),
	}
}

// Ready 在首份完整服务发现快照生效后关闭。它只表示启动同步已经完成，后续
// Watch 失联仍由目录清空和路由失败处理。
func (d *ServiceDirectory) Ready() <-chan struct{} {
	if d == nil {
		return nil
	}
	return d.ready
}

// Replace 应用一份完整的发现快照。
func (d *ServiceDirectory) Replace(instances []Instance) error {
	return d.replaceAt(instances, 0)
}

func (d *ServiceDirectory) replaceAt(instances []Instance, revision int64) error {
	if d.publish != nil {
		return d.publish(instances, revision)
	}
	byID := make(map[string]Instance, len(instances))
	for _, instance := range instances {
		if err := instance.Validate(); err != nil {
			return err
		}
		if _, exists := byID[instance.ID]; exists {
			return ErrInvalidInstance
		}
		byID[instance.ID] = cloneInstance(instance)
	}
	byService := serviceIndex(byID)
	d.mu.Lock()
	// 本批公布已经生效时，积压的旧事件不能再把目录退回准备阶段。
	if revision == 0 || revision >= d.revision {
		d.install(byID, byService, revision)
	}
	d.mu.Unlock()
	d.readyOnce.Do(func() { close(d.ready) })
	return nil
}

func serviceIndex(byID map[string]Instance) map[string][]Instance {
	byService := make(map[string][]Instance)
	for _, instance := range byID {
		for _, service := range instance.Services {
			byService[service] = append(byService[service], instance)
		}
	}
	for service := range byService {
		sort.Slice(byService[service], func(i, j int) bool {
			return byService[service][i].ID < byService[service][j].ID
		})
	}

	return byService
}

// 调用方持有目录写锁。按同一版本切换定向和按服务查询的视图。
func (d *ServiceDirectory) install(byID map[string]Instance, byService map[string][]Instance, revision int64) {
	d.revision = revision
	d.byID = byID
	d.byService = byService
	d.available = true
	for service := range d.next {
		if _, exists := byService[service]; !exists {
			delete(d.next, service)
		}
	}
	d.notifyLocked()
}

// Invalidate 清空当前实例快照，但不把失效事件计作成功的首轮同步。
func (d *ServiceDirectory) Invalidate() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.byID = make(map[string]Instance)
	d.byService = make(map[string][]Instance)
	d.next = make(map[string]uint64)
	d.available = false
	d.revision = 0
	d.notifyLocked()
	d.mu.Unlock()
}

// Changes 返回当前快照变化的通知；调用方应先取得通知，再检查目录，避免漏掉更新。
func (d *ServiceDirectory) Changes() <-chan struct{} {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.changed
}

// Members 从当前有效目录取得指定方向的通信名单。排水中的已知目标仍支持定向访问，
// 但不再参与新分配和广播。Watch 失效时不能把未知成员当成全部退役。
func (d *ServiceDirectory) Members(kind string) ([]*membership.Member, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.available {
		return nil, membership.ErrDirectoryUnavailable
	}
	var members []*membership.Member
	for _, item := range d.byID {
		if item.member == nil || item.member.Kind != kind || item.member.OneWay == "" || item.Status == StatusStarting {
			continue
		}
		c := item.member
		m := &membership.Member{ID: item.ID, State: item.State, EntityHost: item.EntityHost,
			Kind: c.Kind, Name: c.Name, Alias: c.Alias, Endpoint: c.OneWay,
			Events: slices.Clone(c.Events), Routes: slices.Clone(c.Routes), Metadata: maps.Clone(c.Metadata)}
		if item.Status != StatusRunning && m.State != membership.Shut.String() {
			m.State = membership.Hang.String()
		}
		members = append(members, m)
	}
	return members, nil
}

// UnaryTargets 在同一份有效目录中选出可接纳新扇出的通信成员。
// 通信角色由成员声明，不能从服务名、单向地址或是否已建连推断。
func (d *ServiceDirectory) UnaryTargets(kind string) ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.available {
		return nil, membership.ErrDirectoryUnavailable
	}
	var targets []string
	for _, item := range d.byID {
		if item.member == nil || item.member.Kind != kind || item.Endpoint == "" || item.Status != StatusRunning {
			continue
		}
		if membership.AcceptsFanout(item.State) {
			targets = append(targets, item.ID)
		}
	}
	return targets, nil
}

// EntityTargets 在同一有效快照中核对旧归属或列出本服务的实体宿主。
// 旧实例存在但停止接纳时仍返回其 ID，防止误判为已撤销。失效目录不授予接管资格。
func (d *ServiceDirectory) EntityTargets(ctx context.Context, service, owner string) ([]*membership.Member, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.available {
		return nil, membership.ErrDirectoryUnavailable
	}
	target := func(item Instance) *membership.Member {
		m := &membership.Member{ID: item.ID, Alias: service, State: item.State, EntityHost: item.EntityHost}
		if item.Status != StatusRunning {
			m.State = membership.Hang.String()
		}
		return m
	}
	if owner != "" {
		if item, ok := d.byID[owner]; ok {
			if !item.EntityHost || !slices.Contains(item.Services, service) {
				return []*membership.Member{{ID: owner, State: membership.Hang.String()}}, nil
			}
			return []*membership.Member{target(item)}, nil
		}
	}
	var targets []*membership.Member
	for _, item := range d.byService[service] {
		if item.EntityHost {
			targets = append(targets, target(item))
		}
	}
	return targets, nil
}

// IsRetired 仅在有效快照确认身份缺席或地址变化时返回 true；排水和 Watch 失联均不代表退役。
func (d *ServiceDirectory) IsRetired(id, endpoint string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	instance, found := d.byID[id]
	return d.available && (!found || instance.Endpoint != endpoint)
}

func (d *ServiceDirectory) notifyLocked() {
	close(d.changed)
	d.changed = make(chan struct{})
}

// NextInstance 按轮转策略返回下一个 running 状态的服务实例。
func (d *ServiceDirectory) NextInstance(service string) (Instance, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	instances := d.byService[service]
	if len(instances) == 0 {
		return Instance{}, false
	}
	for offset := range len(instances) {
		index := int(d.next[service] % uint64(len(instances)))
		d.next[service]++
		instance := instances[index]
		if instance.Status == StatusRunning {
			return cloneInstance(instance), true
		}
		_ = offset
	}
	return Instance{}, false
}

// RunningInstances 返回指定服务的全部 running 实例快照，保持实例 ID 的稳定排序。
// 调用方可据此实现业务自己的随机、哈希或负载策略；目录不承担实体归属决策。
func (d *ServiceDirectory) RunningInstances(service string) []Instance {
	d.mu.RLock()
	defer d.mu.RUnlock()
	instances := d.byService[service]
	result := make([]Instance, 0, len(instances))
	for _, instance := range instances {
		if instance.Status == StatusRunning {
			result = append(result, cloneInstance(instance))
		}
	}
	return result
}

// LookupInstance 为精确路由返回已知的 running、draining 或 stopping 状态实例。
func (d *ServiceDirectory) LookupInstance(id string) (Instance, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	instance, ok := d.byID[id]
	if !ok || (instance.Status != StatusRunning && instance.Status != StatusDraining && instance.Status != StatusStopping) {
		return Instance{}, false
	}
	return cloneInstance(instance), true
}

// LookupRouteInstance 返回不含可变切片的路由视图。
func (d *ServiceDirectory) LookupRouteInstance(id string) (RouteInstance, bool) {
	return d.lookupRouteInstance("", id)
}

// LookupServiceRouteInstance 在同一快照中检查服务归属，返回不复制切片的路由视图。
func (d *ServiceDirectory) LookupServiceRouteInstance(service, id string) (RouteInstance, bool) {
	if service == "" {
		return RouteInstance{}, false
	}
	return d.lookupRouteInstance(service, id)
}

func (d *ServiceDirectory) lookupRouteInstance(service, id string) (RouteInstance, bool) {
	if d == nil {
		return RouteInstance{}, false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	instance, ok := d.byID[id]
	if !ok || (service != "" && !slices.Contains(instance.Services, service)) || (instance.Status != StatusRunning && instance.Status != StatusDraining && instance.Status != StatusStopping) {
		return RouteInstance{}, false
	}
	return routeInstance(instance), true
}

func cloneInstance(instance Instance) Instance {
	instance.Services = append([]string(nil), instance.Services...)
	instance.Endpoints = maps.Clone(instance.Endpoints)
	return instance
}

func routeInstance(instance Instance) RouteInstance {
	return RouteInstance{
		ID:       instance.ID,
		Endpoint: instance.Endpoint,
		Version:  instance.Version,
		Status:   instance.Status,
	}
}
