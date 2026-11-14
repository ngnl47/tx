package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	txetcd "github.com/ngnl47/tx/etcd"
)

// EtcdSlotStore 将逻辑槽位映射持久化在实例 lease 之外。运行实例消失不会删除
// assignment；正常收尾可条件释放，显式交接通过 PromoteSlot 推进 generation。
type EtcdSlotStore struct {
	registry *EtcdRegistry
}

// Slots 返回与当前 Registry 共用 etcd 客户端的逻辑槽位存储。
func (r *EtcdRegistry) Slots() *EtcdSlotStore {
	if r == nil {
		return nil
	}
	return &EtcdSlotStore{registry: r}
}

func (s *EtcdSlotStore) ResolveSlot(ctx context.Context, slotID string) (SlotAssignment, error) {
	value, _, err := s.ResolveSlotAtRevision(ctx, slotID)
	return value, err
}

// ResolveSlotAtRevision 复用现有客户端，以读快照版本参与缓存合并。
func (s *EtcdSlotStore) ResolveSlotAtRevision(ctx context.Context, slotID string) (SlotAssignment, int64, error) {
	key, err := s.slotKey(slotID)
	if err != nil {
		return SlotAssignment{}, 0, err
	}
	value, ok, revision, err := s.registry.client.GetAtRevision(ctx, key)
	if err != nil {
		return SlotAssignment{}, 0, err
	}
	if !ok {
		return SlotAssignment{}, 0, ErrSlotNotFound
	}
	assignment, err := decodeSlotAssignment(key, value.Value)
	return assignment, revision, err
}

// Watch 先载入完整槽位快照，再持续把 etcd 变更写入本地目录。方法退出前会使
// 目录失效，调用方不得在 Watch 中断期间继续使用旧归属。
func (s *EtcdSlotStore) Watch(ctx context.Context, directory *SlotDirectory) error {
	if directory == nil {
		return ErrSlotDirectoryNil
	}
	prefix, err := s.slotPrefix()
	if err != nil {
		return err
	}
	snapshot, err := s.registry.client.Snapshot(ctx, prefix)
	if err != nil {
		return err
	}
	assignments := make([]SlotAssignment, 0, len(snapshot.Values))
	for _, item := range snapshot.Values {
		assignment, decodeErr := decodeSlotAssignment(item.Key, item.Value)
		if decodeErr != nil {
			return decodeErr
		}
		assignments = append(assignments, assignment)
	}
	if err := directory.ReplaceSnapshot(assignments, snapshot.Revision); err != nil {
		return err
	}
	defer directory.Invalidate()

	revision := snapshot.Revision
	watch := s.registry.client.WatchPrefix(ctx, prefix, revision+1)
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
			changes := make([]slotChange, 0, len(response.Events))
			for _, event := range response.Events {
				if event.Value.ModRevision > revision {
					revision = event.Value.ModRevision
				}
				switch event.Type {
				case txetcd.EventPut:
					assignment, decodeErr := decodeSlotAssignment(event.Value.Key, event.Value.Value)
					if decodeErr != nil {
						return decodeErr
					}
					changes = append(changes, slotChange{assignment: assignment, revision: event.Value.ModRevision})
				case txetcd.EventDelete:
					slotID := strings.TrimPrefix(event.Value.Key, prefix)
					if !validSlotID(slotID) {
						return ErrInvalidSlotAssignment
					}
					changes = append(changes, slotChange{assignment: SlotAssignment{SlotID: slotID}, revision: event.Value.ModRevision, deleted: true})
				default:
					return ErrEtcdWatchClosed
				}
			}
			if err := directory.applyChanges(changes, revision); err != nil {
				return err
			}
		}
	}
}

func (s *EtcdSlotStore) CreateSlot(ctx context.Context, assignment SlotAssignment) error {
	if err := assignment.Validate(); err != nil {
		return err
	}
	if assignment.Released() {
		return ErrInvalidSlotAssignment
	}
	key, err := s.slotKey(assignment.SlotID)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(assignment)
	if err != nil {
		return err
	}
	ok, err := s.writeAssignment(ctx, key, 0, assignment, payload)
	if err != nil {
		return err
	}
	if !ok {
		return ErrSlotConflict
	}
	return nil
}

func (s *EtcdSlotStore) PromoteSlot(ctx context.Context, current, next SlotAssignment) error {
	if err := ValidateSlotPromotion(current, next); err != nil {
		return err
	}
	key, err := s.slotKey(current.SlotID)
	if err != nil {
		return err
	}
	value, ok, err := s.registry.client.Get(ctx, key)
	if err != nil {
		return err
	}
	if !ok {
		return ErrSlotNotFound
	}
	stored, err := decodeSlotAssignment(key, value.Value)
	if err != nil {
		return err
	}
	if stored != current {
		return ErrSlotConflict
	}
	payload, err := json.Marshal(next)
	if err != nil {
		return err
	}
	ok, err = s.writeAssignment(ctx, key, value.ModRevision, next, payload)
	if err != nil {
		return err
	}
	if !ok {
		return ErrSlotConflict
	}
	return nil
}

func (s *EtcdSlotStore) slotKey(slotID string) (string, error) {
	if !validSlotID(slotID) {
		return "", ErrInvalidSlotAssignment
	}
	prefix, err := s.slotPrefix()
	if err != nil {
		return "", err
	}
	return prefix + slotID, nil
}

func (s *EtcdSlotStore) slotPrefix() (string, error) {
	if s == nil || s.registry == nil || s.registry.client == nil {
		return "", ErrEtcdClientNil
	}
	return strings.TrimSuffix(s.registry.config.Prefix, "/instances") + "/slots/", nil
}

func decodeSlotAssignment(key string, payload []byte) (SlotAssignment, error) {
	var assignment SlotAssignment
	if json.Unmarshal(payload, &assignment) != nil || assignment.Validate() != nil || !strings.HasSuffix(key, "/"+assignment.SlotID) {
		return SlotAssignment{}, ErrInvalidSlotAssignment
	}
	return assignment, nil
}

func validSlotID(slotID string) bool {
	return strings.TrimSpace(slotID) != "" && slotID == strings.TrimSpace(slotID) && !strings.Contains(slotID, "/")
}

// CheckSlotCapacity 供交接前预检；最终写入仍须原子复核，预检不占位。
func (s *EtcdSlotStore) CheckSlotCapacity(ctx context.Context, next SlotAssignment) error {
	member, instance, err := s.assignmentMember(ctx, next.RuntimeInstanceID)
	if err != nil || instance.MaxSlotAssignments == 0 {
		return err
	}
	_, err = s.capacitySnapshot(ctx, next, member, instance)
	return err
}

// writeAssignment 在同一 CAS 中复核成员状态、归属和容量；包装存储不能绕过校验。
func (s *EtcdSlotStore) writeAssignment(ctx context.Context, key string, expected int64, next SlotAssignment, payload []byte) (bool, error) {
	root := strings.TrimSuffix(s.registry.config.Prefix, "/instances") + "/"
	for {
		member, instance, err := s.assignmentMember(ctx, next.RuntimeInstanceID)
		if err != nil {
			return false, err
		}
		// 无限额只绑定本次目标成员和槽位，不因无关归属变化扫描或重试。
		if instance.MaxSlotAssignments == 0 {
			return s.registry.client.CompareAndSwapWithRequired(ctx, key, expected, payload, member)
		}
		snapshot, err := s.capacitySnapshot(ctx, next, member, instance)
		if err != nil {
			return false, err
		}
		var actual int64
		memberKey := s.registry.instanceKey(next.RuntimeInstanceID)
		for _, v := range snapshot.Values {
			if v.Key == key {
				actual = v.ModRevision
			}
			if v.Key == memberKey {
				member = v
			}
		}
		if actual != expected {
			return false, ErrSlotConflict
		}
		ok, err := s.registry.client.CompareAndSwapWithinSnapshot(ctx, root, snapshot.Revision, key, expected, payload, member)
		if err != nil || ok {
			return ok, err
		}
		// 明确比较失败才重读；网络结果未知时直接返回，不能改派或重发业务。
	}
}

func (s *EtcdSlotStore) assignmentMember(ctx context.Context, instanceID string) (txetcd.KeyValue, Instance, error) {
	member, exists, err := s.registry.client.Get(ctx, s.registry.instanceKey(instanceID))
	if err != nil {
		return member, Instance{}, err
	}
	var instance Instance
	if exists {
		instance, err = s.registry.decodeInstance(member)
		if err != nil {
			return member, instance, err
		}
	}
	if !exists || (instance.Status != StatusRunning && instance.Status != StatusStarting) {
		return member, instance, ErrSlotRuntimeUnavailable
	}
	return member, instance, nil
}

func (s *EtcdSlotStore) capacitySnapshot(ctx context.Context, next SlotAssignment, member txetcd.KeyValue, instance Instance) (txetcd.Snapshot, error) {
	prefix, _ := s.slotPrefix()
	root := strings.TrimSuffix(s.registry.config.Prefix, "/instances") + "/"
	// 有限额的冷分配扫描现有快照，复核成员与容量；不增加第二份权威表。
	snapshot, err := s.registry.client.Snapshot(ctx, root)
	if err != nil {
		return snapshot, err
	}
	used := 0
	memberFound := false
	for _, v := range snapshot.Values {
		if v.Key == member.Key {
			if !bytes.Equal(v.Value, member.Value) {
				return snapshot, ErrSlotRuntimeUnavailable
			}
			memberFound = true
		}
		if !strings.HasPrefix(v.Key, prefix) {
			continue
		}
		assignment, err := decodeSlotAssignment(v.Key, v.Value)
		if err != nil {
			return snapshot, err
		}
		if assignment.SlotID != next.SlotID && assignment.RuntimeInstanceID == next.RuntimeInstanceID {
			used++
		}
	}
	if !memberFound {
		return snapshot, ErrSlotRuntimeUnavailable
	}
	if used >= instance.MaxSlotAssignments {
		return snapshot, ErrSlotCapacityUnavailable
	}
	return snapshot, nil
}
