package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/internal/discovery/membership"
)

// Publication 汇集同一实例的公开目录和内部通信端点，整批提交后由原进程租约续租。
type Publication struct {
	Instance
	Member membership.Member
}

// communication 只保存通信声明。身份、状态和承载资格始终取自同一份 Instance。
// 业务 Unary 使用 endpoint，单向地址独占 oneway，监听时的临时地址不入库。
type communication struct {
	Name     string             `json:"name,omitempty"`
	Kind     string             `json:"kind,omitempty"`
	Alias    string             `json:"alias,omitempty"`
	Events   []int              `json:"events,omitempty"`
	Routes   []membership.Route `json:"routes,omitempty"`
	OneWay   string             `json:"oneway,omitempty"`
	Metadata map[string]string  `json:"metadata,omitempty"`
}

type instanceRecord struct {
	Instance
	communication
}

func (p Publication) record() instanceRecord {
	item, m := p.Instance, p.Member
	item.Status = StatusRunning
	// 实体承载只由服务装配声明。通信入口仅补齐未指定的工作状态。
	if item.State == "" {
		item.State = m.State
	}
	return instanceRecord{Instance: item, communication: communication{
		Name: m.Name, Kind: m.Kind, Alias: m.Alias, OneWay: m.Endpoint,
		Events: slices.Clone(m.Events), Routes: slices.Clone(m.Routes), Metadata: maps.Clone(m.Metadata),
	}}
}

// 同批认领和远端解码共用此投影。通信声明只读，替换实例时不保留上一轮的路由。
func (r instanceRecord) snapshot() Instance {
	item := r.Instance
	item.member = nil
	if r.Kind != "" {
		c := r.communication
		item.member = &c
	}
	return item
}

// Membership 借出一个实例的成员视图和本实例的状态更新能力，租约及撤销权仍归运行时。
func (runtime *Runtime) Membership() *membership.Handle {
	return membership.Managed(runtime.directory, runtime.updateState)
}

func (runtime *Runtime) updateState(ctx context.Context, id, state string) error {
	r, ok := runtime.registration.(*EtcdRegistration)
	if !ok {
		return ErrInvalidInstance
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := r.registry.instanceKey(id)
	if !slices.Contains(r.keys, key) {
		return ErrInvalidInstance
	}
	return r.updateField(ctx, key, "state", state)
}

// Publish 将不可分配的启动登记替换为每服务一条登记。提交成功后在本机认领同一份记录。
func (runtime *Runtime) Publish(ctx context.Context, entries []Publication) (lease, revision int64, err error) {
	r, ok := runtime.registration.(*EtcdRegistration)
	if !ok {
		return 0, 0, ErrInvalidInstance
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Err() != nil || r.instance.Status != StatusStarting {
		return 0, 0, ErrRegistrationDone
	}
	batch := make([]txetcd.KeyValue, 0, len(entries))
	prepared := make([]Instance, 0, len(entries))
	for _, entry := range entries {
		record := entry.record()
		if record.ProcessID != r.identity.InstanceID || len(record.Services) != 1 || entry.Member.ID != "" && entry.Member.ID != record.ID {
			return 0, 0, ErrInvalidInstance
		}
		if err := r.registry.config.ValidateInstance(record.Instance); err != nil {
			return 0, 0, err
		}
		body, err := json.Marshal(record)
		if err != nil {
			return 0, 0, err
		}
		prepared = append(prepared, record.snapshot())
		batch = append(batch, txetcd.KeyValue{Key: r.registry.instanceKey(record.ID), Value: body})
	}
	revision, err = r.lease.ReplaceWithBatch(ctx, r.starting, batch)
	if err != nil {
		return 0, 0, err
	}
	for _, entry := range batch {
		r.keys = append(r.keys, entry.Key)
	}
	r.instance.Status = StatusRunning
	runtime.directory.adopt(r.identity.InstanceID, prepared, revision)
	return r.lease.ID(), revision, nil
}

// updateField 在同一租约和修订内只改 status 或 state，保留其他字段，绝不重建丢失的登记。
// 调用方持有登记锁，使本进程的工作状态、生命周期更新和撤租有序。
func (r *EtcdRegistration) updateField(ctx context.Context, key, field, value string) error {
	if r.Err() != nil {
		return ErrRegistrationDone
	}
	current, found, err := r.registry.client.Get(ctx, key)
	if err != nil {
		return err
	}
	// 本进程统一撤销登记。此前任一实例缺失或租约变化都表示原身份已失效。
	if !found || current.LeaseID != r.lease.ID() {
		return ErrRuntimeIdentityLost
	}
	var record map[string]json.RawMessage
	if err := json.Unmarshal(current.Value, &record); err != nil {
		return err
	}
	var id string
	if err := json.Unmarshal(record["id"], &id); err != nil || r.registry.instanceKey(id) != key {
		return ErrRuntimeIdentityLost
	}
	record[field], _ = json.Marshal(value)
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	updated, err := r.registry.client.CompareAndSwap(ctx, key, current.ModRevision, payload)
	if err != nil {
		return err
	}
	if !updated {
		return fmt.Errorf("discovery: instance %q changed during %s update", key, field)
	}
	return nil
}

// adopt 将本次已提交的登记合入有效目录，让本机主动输入无需等待 Watch 回环。
// 同修订的完整快照仍可补齐其他进程的变更。失效目录只能由 Watch 全量重建。
func (d *ServiceDirectory) adopt(processID string, entries []Instance, revision int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.available || d.revision >= revision {
		return
	}
	delete(d.byID, processID)
	for _, entry := range entries {
		item := cloneInstance(entry)
		d.byID[item.ID] = item
	}
	d.install(d.byID, serviceIndex(d.byID), revision)
}
