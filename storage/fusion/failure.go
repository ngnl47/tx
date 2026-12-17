package fusion

import (
	"context"
	"errors"
	"fmt"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/task"
)

// 首次插入可能迟于维护删除完成。保留修订与失败阶段，直接调用者也可从错误核查。
type firstInsertError struct {
	stage, typ string
	key        storage.RecordKey
	revision   string
	cause      error
}

func (e *firstInsertError) Error() string {
	return fmt.Sprintf("fusion: verify first Mongo insert %s %v revision=%s stage=%s: %v", e.typ, e.key, e.revision, e.stage, e.cause)
}

func (e *firstInsertError) Unwrap() error { return e.cause }

func (s *Scheduler) recordTaskFailure(ctx context.Context, lease task.DelayTaskLease, err error) {
	canceled := errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.Canceled)
	if s.stats != nil && !canceled {
		s.stats.HandlerErrors.Add(1)
	}
	// 解锁可能合并另一个错误。即使停服或共享后端已阻断，也必须先保留首次插入的核查依据。
	if first, ok := errors.AsType[*firstInsertError](err); ok {
		txlog.ErrorContext(ctx, "fusion first insert requires verification",
			"stage", first.stage, "taskType", first.typ, "taskID", first.key.ID, "shardKey", first.key.ShardKey,
			"revision", first.revision, "attempts", lease.Attempts, "err", first.cause)
		return
	}
	if canceled {
		return
	}
	if owner, ok := s.handler.(interface{ ReportTaskFailure(error) bool }); ok && owner.ReportTaskFailure(err) {
		return
	}
	item := lease.Task
	txlog.ErrorContext(ctx, "delay task handler failed",
		"taskType", item.Type, "taskID", item.ID, "shardKey", item.ShardKey, "err", err)
}

func (s *Scheduler) recordSettlementFailure(ctx context.Context, stage string, item task.DelayTask, err error) {
	if errors.Is(ctx.Err(), context.Canceled) && errors.Is(err, context.Canceled) {
		return
	}
	// 失租由 Save 按实际令牌结果计数。其他错误在此按操作计数，不依赖队列实现。
	if s.stats != nil {
		if errors.Is(err, task.ErrLeaseLost) {
			return
		}
		switch stage {
		case "complete":
			s.stats.CompleteErrors.Add(1)
		case "followup":
			s.stats.FollowupErrors.Add(1)
		case "retry":
			s.stats.RetryErrors.Add(1)
		}
		if _, shared := storage.BackendFromError(err); shared || errors.Is(err, context.DeadlineExceeded) {
			return
		}
	}
	txlog.ErrorContext(ctx, "delay task scheduler failed",
		"stage", stage, "taskType", item.Type, "taskID", item.ID, "err", err)
}
