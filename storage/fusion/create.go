package fusion

import (
	"context"
	"errors"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

// BackfillDocumentWithOptions 创建尚未存在的 Fusion 根记录。
// 与回源共用记录锁，检查冷数据后以 Redis 条件写防止覆盖。索引模式以热数据和 Dirty 确认为准。
// 不等待延迟任务持久发布或 Mongo 回写；inserted=false 表示已有记录，不进行覆盖。
func (s Strategy) BackfillDocumentWithOptions(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, document map[string]any, options storage.ApplyOptions) (inserted bool, err error) {
	if document == nil {
		return false, storage.ErrNilDocument
	}
	if err = storage.ValidateRecordKey(spec, key); err != nil {
		return false, err
	}
	if err = s.Validate(); err != nil {
		return false, err
	}
	if s.Indexed == nil {
		options.TTL, err = (Config{DirtyTTL: s.DirtyTTL}).DirtyTTLFor(spec)
		if err != nil {
			return false, err
		}
	}
	lock, err := s.redisLocker().LockRecord(ctx, spec, key, storage.LockOptions{TTL: s.loadLockTTL(), Wait: s.loadLockWait()})
	if err != nil {
		return false, err
	}
	defer func() {
		var cleanupErr error
		releaseRecordLock(ctx, lock, &cleanupErr)
		// 已确认的插入不能因附带解锁失败退回首次创建；锁仍受既有 TTL 约束。
		if inserted && err == nil {
			if cleanupErr != nil {
				txlog.WarnContext(ctx, "fusion creation succeeded but lock cleanup failed", "err", cleanupErr)
			}
			return
		}
		err = errors.Join(err, cleanupErr)
	}()
	_, exists, err := loadFusionDocument(ctx, s.MongoLoader, "mongo", spec, key)
	if err != nil || exists {
		return false, err
	}
	if s.Indexed != nil {
		store, err := s.Indexed.lookup(spec)
		if err != nil {
			return false, err
		}
		created, hint, err := store.FillLocked(ctx, spec, key, document, lock, true)
		if created && err == nil {
			s.Hints.Publish(hint)
		}
		return created, err
	}
	inserted, err = s.redisBackfiller().BackfillDocumentWithOptions(ctx, spec, key, document, options)
	if err == nil && inserted {
		s.DelaySubmitter.Submit(spec, key)
	}
	return inserted, err
}
