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

// IndexedStore 在记录锁内执行创建、回填、删除和回写确认。Dirty 与业务文档位于同一数据后端。
type IndexedStore interface {
	// Reader 读取无修订的快照或投影，沿用本后端的子键完整性契约。
	Reader() storage.DocumentLoader
	FillLocked(context.Context, meta.TypeSpec, storage.RecordKey, map[string]any, storage.RecordLock, bool) (bool, task.DelayTask, error)
	LoadDirty(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock) (map[string]any, string, error)
	DiscardExpired(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock, time.Time) error
	Confirm(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock, string) (bool, error)
	MarkDeletionLocked(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock) (task.DelayTask, error)
	ConfirmDeletion(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock) error
}

// ExpiredDirtyError 表示首次应回写时间已过去一个脏数据保留期，且热记录整组消失。
// 读取仍须报错。只有 Save 消费者可以记录损失并尝试移除该成员。
type ExpiredDirtyError struct {
	RedisKey string
	DueAt    time.Time
}

func (e *ExpiredDirtyError) Error() string {
	return fmt.Sprintf("fusion: expired dirty record %s due at %s", e.RedisKey, e.DueAt)
}

type IndexedStores map[string]IndexedStore

func (stores IndexedStores) lookup(spec meta.TypeSpec) (IndexedStore, error) {
	if spec.Redis != nil && spec.Storage.Mode == meta.StorageModeFusion {
		if store := stores[spec.Redis.Route.Type]; store != nil {
			return store, nil
		}
	}
	return nil, fmt.Errorf("fusion: indexed store not configured for %s", spec.Type.Ref.FullName)
}

// 每个数据后端由一个循环驱动。每次仅检查一页，分页期间冻结水位，避免热槽持续追加而饿死后面的槽。
type Recovery struct {
	Stats  *task.SaveStats
	Source interface {
		NextDirtyBlock(context.Context, int) (int, error)
		DirtyPage(context.Context, int, string, time.Time, int) ([]task.DelayTask, string, error)
	}
	Save interface {
		EnqueueMissing(context.Context, task.DelayTask) error
	}

	// 扫描进度只由当前后端的补漏循环推进。
	slot, remaining int
	from            string
	through         time.Time
}

const (
	dirtyBlock    = 64
	dirtyPage     = 64
	dirtyInterval = time.Hour / 16384
	dirtyGrace    = 20 * time.Minute
)

// RunOnce 不与自身并发。已有任务和失败退避由 Save 端原子保留。
func (r *Recovery) RunOnce(ctx context.Context, now time.Time) error {
	if r.remaining == 0 {
		start, err := r.Source.NextDirtyBlock(ctx, dirtyBlock)
		if err != nil {
			r.recordPage(ctx, now, nil, false, err)
			return err
		}
		r.slot, r.remaining = start, dirtyBlock
	}
	if r.from == "" {
		r.through = now.Add(-dirtyGrace)
	}
	items, next, err := r.Source.DirtyPage(ctx, r.slot, r.from, r.through, dirtyPage)
	r.recordPage(ctx, now, items, next == "", err)
	r.from = next
	if next == "" {
		r.slot++
		r.remaining--
	}
	// 同页可能有多条孤立 pending，需逐条核查。共享后端故障仍在首错处结束本页。
	for _, item := range items {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		item.Action = delayedSaveAction
		if e := r.Save.EnqueueMissing(ctx, item); e != nil {
			if ctx.Err() == nil {
				txlog.WarnContext(ctx, "fusion dirty recovery failed", "stage", "repair",
					"taskType", item.Type, "taskID", item.ID, "err", e)
			}
			err = errors.Join(err, e)
			if _, failed := storage.BackendFromError(e); failed {
				break
			}
		}
	}
	return err
}

func (r *Recovery) recordPage(ctx context.Context, now time.Time, items []task.DelayTask, last bool, err error) {
	if err != nil && ctx.Err() == nil {
		txlog.WarnContext(ctx, "fusion dirty recovery failed", "stage", "page", "err", err)
	}
	stats := r.Stats
	if stats == nil {
		return
	}
	if err != nil {
		stats.PageErrors.Add(1)
	} else {
		stats.PagesOK.Add(1)
		if last {
			stats.SlotsCompleted.Add(1)
		}
	}
	// 即使同页有坏记录或后续 Save 断供，已读出的有效候选仍计入年龄分组。
	var day uint64
	for i := range items {
		if now.Sub(items[i].DueAt) >= 24*time.Hour {
			day++
		}
	}
	if day > 0 {
		stats.CandidatesDay.Add(day)
	}
	if recent := uint64(len(items)) - day; recent > 0 {
		stats.CandidatesRecent.Add(recent)
	}
}

func (r *Recovery) Start(ctx waitGroupContext) error {
	if r.Source == nil || r.Save == nil {
		return ErrDelayTaskDependenciesNotConfigured
	}
	return ctx.Go(func(ctx context.Context) {
		timer := time.NewTimer(dirtyInterval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-timer.C:
				delay := dirtyInterval
				if err := r.RunOnce(ctx, now); err != nil && ctx.Err() == nil {
					delay = defaultRetryInitialDelay
				}
				timer.Reset(delay)
			}
		}
	})
}
