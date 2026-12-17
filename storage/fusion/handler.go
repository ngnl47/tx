package fusion

import (
	"context"
	"errors"
	"fmt"
	"time"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/task"
)

type StorageTaskHandler struct {
	stats               *task.SaveStats
	indexed             IndexedStores
	types               meta.TypeRegistry
	redisLoader         storage.DocumentLoader
	mongoReplace        storage.VersionedDocumentReplacer
	redisRevisionReader storage.RecordRevisionReader
	redisRevisionTTL    storage.RevisionTTLApplier
	redisLocker         storage.RecordLocker
	delayedSaveQueue    DelayedSaveQueue
}

type DelayTaskHandlerOptions struct {
	Stats               *task.SaveStats
	Indexed             IndexedStores
	RedisRevisionReader storage.RecordRevisionReader
	RedisRevisionTTL    storage.RevisionTTLApplier
	RedisLocker         storage.RecordLocker
	DelayedSaveQueue    DelayedSaveQueue
}

func NewDelayTaskHandler(types meta.TypeRegistry, redisLoader storage.DocumentLoader, mongoReplace storage.VersionedDocumentReplacer, redisLocker storage.RecordLocker) *StorageTaskHandler {
	revisionReader, _ := redisLoader.(storage.RecordRevisionReader)
	revisionTTL, _ := redisLoader.(storage.RevisionTTLApplier)
	return NewDelayTaskHandlerWithOptions(types, redisLoader, mongoReplace, DelayTaskHandlerOptions{
		RedisRevisionReader: revisionReader,
		RedisRevisionTTL:    revisionTTL,
		RedisLocker:         redisLocker,
	})
}

func NewDelayTaskHandlerWithOptions(types meta.TypeRegistry, redisLoader storage.DocumentLoader, mongoReplace storage.VersionedDocumentReplacer, options DelayTaskHandlerOptions) *StorageTaskHandler {
	return &StorageTaskHandler{
		stats:               options.Stats,
		indexed:             options.Indexed,
		types:               types,
		redisLoader:         redisLoader,
		mongoReplace:        mongoReplace,
		redisRevisionReader: options.RedisRevisionReader,
		redisRevisionTTL:    options.RedisRevisionTTL,
		redisLocker:         options.RedisLocker,
		delayedSaveQueue:    options.DelayedSaveQueue,
	}
}

// HasDirtyIndex 表示遗漏的回写可由数据侧索引重新发现。
func (h *StorageTaskHandler) HasDirtyIndex() bool {
	return h != nil && h.indexed != nil
}

// 修订变化只向调度器传递续排间隔，不在记录锁内或解锁后单独写 Save。
type saveFollowup time.Duration

func (saveFollowup) Error() string { return ErrSaveRequeue.Error() }
func (saveFollowup) Unwrap() error { return ErrSaveRequeue }

// HandleDelayTask 执行一次回写。索引模式下修订变化由调度器随当前租约结算。
func (h *StorageTaskHandler) HandleDelayTask(ctx context.Context, item task.DelayTask) error {
	if err := task.ValidateDelayTask(item); err != nil {
		return err
	}
	if h == nil || isNilFusionDependency(h.types) {
		return ErrDelayTaskDependenciesNotConfigured
	}
	spec, ok := h.types.Lookup(meta.TypeRef{FullName: item.Type})
	if !ok {
		return fmt.Errorf("fusion: unknown delayed task type %q", item.Type)
	}
	key := storage.RecordKey{
		ID:       item.ID,
		ShardKey: item.ShardKey,
	}
	if item.Action != delayedSaveAction {
		return fmt.Errorf("fusion: unknown delayed task action %q", item.Action)
	}
	return h.handleSave(ctx, spec, key)
}

// 从取锁前开始共用一次预算，取调用方与锁租期的较短值，留一成给解锁和 Save 结算。
// 调度器保留父上下文，操作超时不会直接取消当前租约的退避登记。
func saveDeadline(ctx context.Context) time.Time {
	start := time.Now()
	budget := defaultLoadLockTTL
	if end, ok := ctx.Deadline(); ok {
		budget = min(budget, end.Sub(start))
	}
	return start.Add(budget - budget/10)
}

// 定时器回调可能晚于截止时刻。即使上一步迟到且返回成功，也不能再发起下一次存储操作。
func saveBudgetErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// handleSave 在记录锁内按同一截止时间推进回写，超时后等待在途调用返回再解锁。
//
//	取锁 → 读 Mongo 版本 → 读热快照 → 条件写 Mongo → 确认修订 → 解锁
//
// 索引模式只在确认成功时清脏。调度器在解锁后独立结算 Save 租约。
func (h *StorageTaskHandler) handleSave(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) (err error) {
	if isNilFusionDependency(h.mongoReplace) || isNilFusionDependency(h.redisLocker) {
		return fmt.Errorf("%w: delayed save requires mongo replacer and record locker", ErrDelayTaskDependenciesNotConfigured)
	}
	convergeTTL := spec.Storage.DelayDelete.Duration > 0
	if h.indexed == nil {
		if isNilFusionDependency(h.redisLoader) {
			return fmt.Errorf("%w: delayed save requires redis loader", ErrDelayTaskDependenciesNotConfigured)
		}
		if convergeTTL && (isNilFusionDependency(h.redisRevisionReader) || isNilFusionDependency(h.redisRevisionTTL)) {
			return fmt.Errorf("%w: delayed save TTL convergence requires revision reader and revision TTL applier", ErrDelayTaskDependenciesNotConfigured)
		}
	}
	deadline := saveDeadline(ctx)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	lock, err := h.redisLocker.LockRecord(ctx, spec, key, storage.LockOptions{TTL: defaultLoadLockTTL, Wait: defaultLoadLockWait})
	if err != nil {
		return err
	}
	if isNilFusionDependency(lock) {
		return fmt.Errorf("%w: delayed save received nil record lock", ErrDelayTaskDependenciesNotConfigured)
	}
	defer releaseRecordLock(ctx, lock, &err)
	if err := saveBudgetErr(ctx); err != nil {
		return err
	}
	// 基线必须早于 Redis 快照；冲突后重新执行完整任务，不能给旧快照换新版本。
	version, versionErr := h.mongoReplace.ReadDocumentVersion(ctx, spec, key)
	if err := saveBudgetErr(ctx); err != nil {
		return errors.Join(versionErr, err)
	}
	// 两种模式的首次插入都可能应答不明。只携带本次快照已有的修订，不额外读取。
	replace := func(doc map[string]any, revision string) error {
		err := h.mongoReplace.ReplaceDocumentAtVersion(ctx, spec, key, doc, version)
		if err != nil && !version.Exists {
			return &firstInsertError{stage: "insert", typ: spec.Type.Ref.FullName, key: key, revision: revision, cause: err}
		}
		return err
	}
	if h.indexed != nil {
		store, err := h.indexed.lookup(spec)
		if err != nil {
			return err
		}
		doc, revision, err := store.LoadDirty(ctx, spec, key, lock)
		if expired := saveBudgetErr(ctx); expired != nil {
			return errors.Join(versionErr, err, expired)
		}
		if errors.Is(err, storage.ErrDeletionPending) {
			// 修复损坏记录时连 Mongo 版本也可能无效，按 ID 删除不依赖该版本。
			return finishIndexedDeletion(ctx, spec, key, h.mongoReplace, store, lock, deadline)
		}
		if versionErr != nil {
			return errors.Join(versionErr, err)
		}
		if expired, ok := errors.AsType[*ExpiredDirtyError](err); ok {
			// 先留下可检索的损失记录，即使清理应答丢失也能追查。
			if h.stats != nil {
				h.stats.LastExpired.Store(time.Now().Unix())
				h.stats.Expired.Add(1)
			}
			txlog.ErrorContext(ctx, "fusion dirty record expired before save",
				"taskType", spec.Type.Ref.FullName, "taskID", key.ID, "shardKey", key.ShardKey,
				"redisRoute", spec.Redis.Route.Type, "redisKey", expired.RedisKey,
				"firstDueAt", expired.DueAt, "mongoExists", version.Exists)
			return store.DiscardExpired(ctx, spec, key, lock, expired.DueAt)
		}
		if err != nil || doc == nil {
			return err
		}
		if err = replace(doc, revision); err != nil {
			return err
		}
		var applied bool
		if err = saveBudgetErr(ctx); err == nil {
			applied, err = store.Confirm(ctx, spec, key, lock, revision)
		}
		if err != nil && !version.Exists {
			return &firstInsertError{stage: "confirm", typ: spec.Type.Ref.FullName, key: key, revision: revision, cause: err}
		}
		if h.stats != nil && err == nil {
			if applied {
				h.stats.Confirmed.Add(1)
			} else {
				h.stats.RevisionChanged.Add(1)
			}
		}
		if err == nil && !applied {
			return saveFollowup(spec.Storage.DelaySave.Duration)
		}
		return err
	}
	if versionErr != nil {
		return versionErr
	}
	var revision string
	var revisionErr error
	if convergeTTL {
		revision, revisionErr = h.redisRevisionReader.ReadRecordRevision(ctx, spec, key)
		if err := saveBudgetErr(ctx); err != nil {
			return errors.Join(revisionErr, err)
		}
	}
	doc, exists, err := h.redisLoader.LoadDocument(ctx, spec, key)
	if expired := saveBudgetErr(ctx); expired != nil {
		return errors.Join(err, expired)
	}
	if errors.Is(err, storage.ErrDeletionPending) {
		return finishDeletion(ctx, spec, key, h.mongoReplace, h.redisLoader)
	}
	if err != nil {
		return err
	}
	if err := storage.ValidateDocumentResult(doc, exists); err != nil {
		return fmt.Errorf("fusion: delayed save redis document loader: %w", err)
	}
	if !exists {
		if !version.Exists {
			return nil
		}
		return fmt.Errorf("fusion: delayed save redis document: %w", storage.ErrNotExists)
	}
	// 删除标记和已完成删除没有普通文档版本；仅正常落盘需要有效 revision。
	if revisionErr != nil {
		return revisionErr
	}
	if err := replace(doc, revision); err != nil {
		return err
	}
	if err := saveBudgetErr(ctx); err != nil || !convergeTTL {
		return err
	}
	applied, _, err := h.redisRevisionTTL.ApplyTTLWithRevision(ctx, spec, key, revision, spec.Storage.DelayDelete.Duration)
	if err != nil || applied {
		return err
	}
	if err := saveBudgetErr(ctx); err != nil {
		return err
	}
	return h.requeueSave(ctx, spec, key)
}

func (h *StorageTaskHandler) requeueSave(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) error {
	if isNilFusionDependency(h.delayedSaveQueue) {
		return fmt.Errorf("%w: delayed save requeue requires delay queue", ErrDelayTaskDependenciesNotConfigured)
	}
	return h.delayedSaveQueue.Enqueue(ctx, DelayedSave{
		Type:     spec.Type.Ref,
		Key:      key,
		RunAfter: spec.Storage.DelaySave.Duration,
	})
}
