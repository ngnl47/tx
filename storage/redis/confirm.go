package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ngnl47/tx/internal/redisslot"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/task"
)

func dirtyMember(spec meta.TypeSpec, key storage.RecordKey) (string, error) {
	member, err := (task.DelayTask{Type: spec.Type.Ref.FullName, ID: key.ID, ShardKey: key.ShardKey}).MarshalRecord()
	return string(member), err
}

// FillLocked 在同一个记录锁内区分条件创建和清洁回填。仅新建脏根返回发布提示。
func (f *FusionStore) FillLocked(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, doc map[string]any, lock storage.RecordLock, create bool) (bool, task.DelayTask, error) {
	var hint task.DelayTask
	var err error
	if create {
		hint, err = f.Create(ctx, spec, key, doc, lock)
	} else {
		err = f.Backfill(ctx, spec, key, doc, lock)
	}
	if errors.Is(err, ErrRecordExists) {
		return false, task.DelayTask{}, nil
	}
	return err == nil, hint, err
}

// 锁内读取、确认和物理删除共用同一键序及索引身份，脚本执行时再核对令牌。
func (f *FusionStore) lockedRecord(spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock) ([]string, string, string, error) {
	if err := f.validate(spec, key); err != nil {
		return nil, "", "", err
	}
	prefix := redisKeyPrefix(spec, key)
	held, ok := lock.(*recordLock)
	if !ok || held == nil || held.key != prefix+"@lock" {
		return nil, "", "", ErrRecordLockLost
	}
	member, err := dirtyMember(spec, key)
	if err != nil {
		return nil, "", "", err
	}
	keys := append(redisRecordKeys(spec, prefix), held.key, dirtyIndex(f.namespace, redisslot.Of(prefix)))
	return keys, held.token, member, nil
}

// Confirm 在 Mongo 确认后核对锁和快照修订。返回 false 表示期间有新写入，须安排后续任务。
func (f *FusionStore) Confirm(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock, revision string) (bool, error) {
	if !isRecordRevision(revision) {
		return false, ErrRevisionConflict
	}
	keys, token, member, err := f.lockedRecord(spec, key, lock)
	if err != nil {
		return false, err
	}
	ttl := spec.Storage.DelayDelete.Duration
	if ttl != 0 {
		if err := storage.ValidateExpiringTTL(ttl); err != nil {
			return false, err
		}
	}
	return f.settle(ctx, keys, token, revision, member, ttl.Milliseconds())
}

// DiscardExpired 只处理整组热键已消失且超过保留期的记录，不写 Mongo。
func (f *FusionStore) DiscardExpired(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock, due time.Time) error {
	if time.Since(due) < f.config.EffectiveDirtyTTL() {
		return ErrOrphanedRecord
	}
	keys, token, member, err := f.lockedRecord(spec, key, lock)
	if err != nil {
		return err
	}
	ok, err := f.settle(ctx, keys, token, "expired", member, due.UnixMilli())
	if err == nil && !ok {
		return ErrRevisionConflict
	}
	return err
}

func (f *FusionStore) settle(ctx context.Context, keys []string, token, revision, member string, millis int64) (bool, error) {
	result, err := f.confirm(ctx, keys, token, revision, member, millis)
	if err != nil {
		return false, err
	}
	switch result {
	case scriptResultOK:
		return true, nil
	case scriptResultStale:
		return false, nil
	case "lock":
		return false, ErrRecordLockLost
	case "orphan":
		return false, ErrOrphanedRecord
	default:
		return false, fmt.Errorf("redis: unexpected confirm result %q", result)
	}
}
