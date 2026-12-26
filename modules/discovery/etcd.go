package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/internal/discovery/membership"
)

var (
	ErrEtcdClientNil    = errors.New("discovery: etcd client is nil")
	ErrEtcdWatchClosed  = errors.New("discovery: etcd watch closed")
	ErrEtcdLeaseLost    = errors.New("discovery: etcd lease lost")
	ErrRegistrationDone = errors.New("discovery: registration is closed")
)

type EtcdRegistry struct {
	client     *txetcd.Client
	config     EtcdConfig
	ownsClient bool
}

// NewEtcdRegistry 创建并持有 etcd 客户端。
func NewEtcdRegistry(ctx context.Context, config EtcdConfig) (*EtcdRegistry, error) {
	config, err := config.Normalize()
	if err != nil {
		return nil, err
	}
	client, err := txetcd.New(ctx, config.clientConfig())
	if err != nil {
		return nil, err
	}
	registry, err := NewEtcdRegistryWithClient(client, config)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	registry.ownsClient = true
	return registry, nil
}

// NewEtcdRegistryWithClient 借用已有客户端，Close 不关闭它。
func NewEtcdRegistryWithClient(client *txetcd.Client, config EtcdConfig) (*EtcdRegistry, error) {
	if client == nil {
		return nil, ErrEtcdClientNil
	}
	config, err := config.Normalize()
	if err != nil {
		return nil, err
	}
	return &EtcdRegistry{client: client, config: config}, nil
}

func (r *EtcdRegistry) Close() error {
	if r == nil || r.client == nil || !r.ownsClient {
		return nil
	}
	return r.client.Close()
}

// Register 生成本次运行的 InstanceID，并用独立租约注册实例。
func (r *EtcdRegistry) Register(ctx context.Context, appID string, descriptor Instance) (*EtcdRegistration, error) {
	if descriptor.ID != "" {
		return nil, ErrInvalidInstance
	}
	identity, err := newRuntimeIdentity(appID)
	if err != nil {
		return nil, err
	}
	descriptor.ID = identity.InstanceID
	if err := r.config.ValidateInstance(descriptor); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(descriptor)
	if err != nil {
		return nil, err
	}
	lease, err := r.client.Grant(ctx, r.config.LeaseTTL)
	if err != nil {
		return nil, err
	}
	starting, created, err := lease.Create(ctx, r.instanceKey(descriptor.ID), payload)
	if err == nil && !created {
		err = fmt.Errorf("discovery: instance %q already registered", descriptor.ID)
	}
	if err != nil {
		return nil, errors.Join(err, lease.Revoke(context.WithoutCancel(ctx)))
	}
	return &EtcdRegistration{
		registry: r,
		starting: starting,
		identity: identity,
		instance: cloneInstance(descriptor),
		lease:    lease,
	}, nil
}

// ReadDirectory 供没有常驻 Watch 的独立工具权威读取一次。校验和成员投影与运行时相同。
func ReadDirectory(ctx context.Context, client *txetcd.Client, prefix string) (*ServiceDirectory, error) {
	if client == nil {
		return nil, ErrEtcdClientNil
	}
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return nil, ErrInvalidEtcdConfig
	}
	r := EtcdRegistry{client: client, config: EtcdConfig{Prefix: prefix}}
	directory := NewServiceDirectory()
	if _, _, err := r.loadSnapshot(ctx, directory); err != nil {
		return nil, err
	}
	return directory, nil
}

// ReadEntityTargets 借用客户端，从同一份实例快照查询实体宿主。
func ReadEntityTargets(ctx context.Context, client *txetcd.Client, prefix, service, owner string) ([]*membership.Member, error) {
	d, err := ReadDirectory(ctx, client, prefix)
	if err != nil {
		return nil, err
	}
	return d.EntityTargets(ctx, service, owner)
}

func (r *EtcdRegistry) loadSnapshot(ctx context.Context, directory *ServiceDirectory) ([]Instance, int64, error) {
	snapshot, err := r.client.Snapshot(ctx, r.watchPrefix())
	if err != nil {
		return nil, 0, err
	}
	instances, err := r.decodeSnapshot(snapshot.Values)
	if err != nil {
		return nil, 0, err
	}
	return instances, snapshot.Revision, directory.replaceAt(instances, snapshot.Revision)
}

// Watch 持续用 etcd 快照更新目录，直到 ctx 取消或 etcd 返回错误。
func (r *EtcdRegistry) Watch(ctx context.Context, directory *ServiceDirectory) error {
	if directory == nil {
		return ErrInvalidInstance
	}
	instances, revision, err := r.loadSnapshot(ctx, directory)
	if err != nil {
		return err
	}
	current := make(map[string]Instance, len(instances))
	for _, instance := range instances {
		current[instance.ID] = instance
	}
	prefix := r.watchPrefix()
	watch := r.client.WatchPrefix(ctx, prefix, revision+1)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case response, ok := <-watch:
			if !ok {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return ErrEtcdWatchClosed
			}
			if response.Err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return mapEtcdWatchError(response.Err)
			}
			if len(response.Events) == 0 {
				continue
			}
			for _, event := range response.Events {
				switch event.Type {
				case txetcd.EventPut:
					instance, err := r.decodeInstance(event.Value)
					if err != nil {
						return err
					}
					current[instance.ID] = instance
				case txetcd.EventDelete:
					delete(current, strings.TrimPrefix(event.Value.Key, prefix))
				default:
					return ErrEtcdWatchClosed
				}
			}
			instances = instances[:0]
			for _, instance := range current {
				instances = append(instances, instance)
			}
			if err := directory.replaceAt(instances, response.Events[len(response.Events)-1].Value.ModRevision); err != nil {
				return err
			}
		}
	}
}

type EtcdRegistration struct {
	registry *EtcdRegistry
	lease    *txetcd.Lease
	starting txetcd.KeyValue
	keys     []string

	mu       sync.Mutex
	identity RuntimeIdentity
	instance Instance
}

func (r *EtcdRegistration) Done() <-chan struct{} {
	return r.lease.Done()
}

func (r *EtcdRegistration) Err() error {
	err := r.lease.Err()
	if errors.Is(err, txetcd.ErrLeaseStopped) {
		return ErrRegistrationDone
	}
	if errors.Is(err, txetcd.ErrLeaseLost) {
		return ErrEtcdLeaseLost
	}
	return err
}

// Identity 返回当前注册持有的运行身份。
func (r *EtcdRegistration) Identity() RuntimeIdentity {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.identity
}

// Instance 返回当前注册的实例描述副本。
func (r *EtcdRegistration) Instance() Instance {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneInstance(r.instance)
}

func (r *EtcdRegistration) SetStatus(ctx context.Context, status Status) error {
	if !status.Valid() {
		return ErrInvalidInstance
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := r.keys
	if len(keys) == 0 {
		keys = []string{r.starting.Key}
	}
	var result error
	for _, key := range keys {
		result = errors.Join(result, r.updateField(ctx, key, "status", string(status)))
	}
	if result == nil {
		r.instance.Status = status
	}
	return result
}

// Close 撤销本次启动持有的租约和剩余登记，保留先前的失租原因。
func (r *EtcdRegistration) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lease.Revoke(ctx)
}

func (r *EtcdRegistry) instanceKey(id string) string {
	return r.config.Prefix + "/" + id
}

func (r *EtcdRegistry) watchPrefix() string {
	return r.config.Prefix + "/"
}

func (r *EtcdRegistry) decodeSnapshot(values []txetcd.KeyValue) ([]Instance, error) {
	instances := make([]Instance, 0, len(values))
	for _, value := range values {
		instance, err := r.decodeInstance(value)
		if err != nil {
			return nil, err
		}
		instances = append(instances, instance)
	}
	sort.Slice(instances, func(i, j int) bool {
		return instances[i].ID < instances[j].ID
	})
	return instances, nil
}

func (r *EtcdRegistry) decodeInstance(value txetcd.KeyValue) (Instance, error) {
	var record instanceRecord
	if json.Unmarshal(value.Value, &record) != nil {
		return Instance{}, ErrInvalidInstance
	}
	instance := record.snapshot()
	if err := r.config.ValidateInstance(instance); err != nil {
		return Instance{}, err
	}
	if r.instanceKey(instance.ID) != value.Key {
		return Instance{}, ErrInvalidInstance
	}
	return instance, nil
}

func mapEtcdWatchError(err error) error {
	if errors.Is(err, txetcd.ErrWatchClosed) {
		return ErrEtcdWatchClosed
	}
	return err
}
