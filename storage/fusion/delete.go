package fusion

import (
	"context"
	"fmt"
	"time"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

// ApplyDelete 同步完成删除，失败保留 Redis 删除意图并由既有延迟任务重试。
// 与回源、创建及延迟落盘共用记录锁，不承诺跨后端原子事务。
func (s Strategy) ApplyDelete(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) (err error) {
	if err = storage.ValidateRecordKey(spec, key); err != nil {
		return err
	}
	if _, ok := s.MongoLoader.(storage.DeleteApplier); !ok {
		return fmt.Errorf("fusion: mongo deletion is not configured")
	}
	var indexed IndexedStore
	var marker storage.DeletionMarker
	if s.Indexed != nil {
		indexed, err = s.Indexed.lookup(spec)
		if err != nil {
			return err
		}
	} else {
		var ok bool
		if marker, ok = s.RedisApplier.(storage.DeletionMarker); !ok {
			return fmt.Errorf("fusion: deletion marker is not configured")
		}
		if _, ok := s.RedisApplier.(storage.DeleteApplier); !ok {
			return fmt.Errorf("fusion: redis deletion is not configured")
		}
	}
	if err = s.Validate(); err != nil {
		return err
	}
	ttl := s.loadLockTTL()
	deadline := time.Now().Add(ttl)
	lock, err := s.redisLocker().LockRecord(ctx, spec, key, storage.LockOptions{TTL: ttl, Wait: s.loadLockWait()})
	if err != nil {
		return err
	}
	defer func() { releaseRecordLock(ctx, lock, &err) }()
	if indexed != nil {
		hint, err := indexed.MarkDeletionLocked(ctx, spec, key, lock)
		if err != nil {
			return err
		}
		// 进程在收尾前退出仍有 Dirty，正常同步删除无需额外发布一条空任务。
		err = finishIndexedDeletion(ctx, spec, key, s.MongoLoader, indexed, lock, deadline)
		if err != nil {
			s.Hints.Publish(hint)
		}
		return err
	}
	if err = marker.MarkDeletion(ctx, spec, key); err != nil {
		return err
	}
	s.DelaySubmitter.Submit(spec, key)
	return finishDeletion(ctx, spec, key, s.MongoLoader, s.RedisApplier)
}

// 主动删除和后台恢复都先确认 Mongo，再以当前令牌和删除意图清理 Redis。
// 从取锁前保守计时，期限只能限制等待，无法撤回已发给 Mongo 的请求。
func finishIndexedDeletion(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, mongo any, store IndexedStore, lock storage.RecordLock, deadline time.Time) error {
	cold, ok := mongo.(storage.DeleteApplier)
	if !ok {
		return fmt.Errorf("fusion: mongo deletion is not configured")
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := cold.ApplyDelete(ctx, spec, key); err != nil {
		return fmt.Errorf("fusion: delete Mongo %s %v: %w", spec.Type.Ref.FullName, key, err)
	}
	if err := store.ConfirmDeletion(ctx, spec, key, lock); err != nil {
		return fmt.Errorf("fusion: confirm deletion %s %v after Mongo: %w", spec.Type.Ref.FullName, key, err)
	}
	return nil
}

func finishDeletion(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, mongo, redis any) error {
	cold, ok := mongo.(storage.DeleteApplier)
	if !ok {
		return fmt.Errorf("fusion: mongo deletion is not configured")
	}
	hot, ok := redis.(storage.DeleteApplier)
	if !ok {
		return fmt.Errorf("fusion: redis deletion is not configured")
	}
	if err := cold.ApplyDelete(ctx, spec, key); err != nil {
		return err
	}
	return hot.ApplyDelete(ctx, spec, key)
}
