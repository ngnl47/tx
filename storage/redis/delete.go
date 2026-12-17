package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	"github.com/ngnl47/tx/storage/task"
)

// MarkDeletionLocked 用无期限的删除意图替换热文档，同时保留可供补漏的 Dirty 成员。
func (f *FusionStore) MarkDeletionLocked(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock) (task.DelayTask, error) {
	item := (fusion.DelayedSave{Type: spec.Type.Ref, Key: key, RunAfter: spec.Storage.DelaySave.Duration}).Task(time.Now())
	if err := task.ValidateDelayTask(item); err != nil {
		return task.DelayTask{}, err
	}
	if err := f.deleteRecord(ctx, spec, key, lock, item.DueAt); err != nil {
		return task.DelayTask{}, err
	}
	return item, nil
}

// ConfirmDeletion 仅在同步删除 Mongo 成功或确认不存在后调用。
func (f *FusionStore) ConfirmDeletion(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock) error {
	return f.deleteRecord(ctx, spec, key, lock, time.Time{})
}

func (f *FusionStore) deleteRecord(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock, due time.Time) error {
	keys, token, member, err := f.lockedRecord(spec, key, lock)
	if err != nil {
		return err
	}
	if err := validateFusionKeys(keys); err != nil {
		return err
	}
	args := []any{token, member}
	if !due.IsZero() {
		args = append(args, due.UnixMilli())
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	result, err := f.remove(ctx, keys, args...)
	if err != nil {
		return fmt.Errorf("%w: %w", storage.ErrCommitUnknown, err)
	}
	switch result {
	case scriptResultOK:
		return nil
	case "lock":
		return ErrRecordLockLost
	case scriptResultStale:
		return fmt.Errorf("redis: deletion intent changed: %w", ErrRevisionConflict)
	case "index":
		return fmt.Errorf("redis: invalid Fusion deletion index")
	default:
		return fmt.Errorf("%w: unexpected deletion result %q", storage.ErrCommitUnknown, result)
	}
}
