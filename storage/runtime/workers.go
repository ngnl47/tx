package runtime

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/lifecycle"
)

var (
	errDispatcherMissing    = errors.New("storage runtime: fusion delay task dispatcher is not configured")
	errWorkerContextMissing = errors.New("storage runtime: worker lifecycle context is not configured")
)

// StartDelayTaskDispatcher 启动 Fusion 本地延迟任务登记器。
func (s *Runtime) StartDelayTaskDispatcher(ctx lifecycle.Tasks) error {
	if s == nil {
		return ErrNotConfigured
	}
	if ctx == nil {
		return errWorkerContextMissing
	}
	if s.delayDispatcher == nil {
		return errDispatcherMissing
	}
	return s.delayDispatcher.Start(ctx)
}

// DrainDelayTaskDispatcher 将本地待发登记发布到延迟任务队列，不等待 Mongo 回写。
// 宿主须先停止产生新登记。默认模式必须全部发布。索引模式等待在途工作退出后，
// 允许仅将已有 Dirty 保护的剩余提示交由补漏，等待在途超时仍须再次排水。
func (s *Runtime) DrainDelayTaskDispatcher(ctx context.Context) error {
	if s == nil {
		return ErrNotConfigured
	}
	if s.delayDispatcher == nil {
		return errDispatcherMissing
	}
	return s.delayDispatcher.Drain(ctx)
}

// StartDelayScheduler 启动 Redis 延迟任务消费循环。
func (s *Runtime) StartDelayScheduler(ctx lifecycle.Tasks) error {
	if s == nil {
		return ErrNotConfigured
	}
	if ctx == nil {
		return errWorkerContextMissing
	}
	if s.delayWorker == nil {
		return ErrWorkerNotConfigured
	}
	if s.indexed != nil {
		for _, recovery := range s.indexed.recovery {
			if err := recovery.Start(ctx); err != nil {
				return err
			}
		}
	}
	return s.delayWorker.Start(ctx)
}
