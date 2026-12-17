package fusion

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/storage/task"
)

const (
	defaultSchedulerBatchSize    = 100
	defaultSchedulerPollInterval = time.Second
)

// DelayTaskHandler 执行一次延迟任务。使用 Dirty 补漏的处理器及其包装器
// 应同时提供 HasDirtyIndex() bool，让旧租约失效后停止补登记。
type DelayTaskHandler interface {
	HandleDelayTask(context.Context, task.DelayTask) error
}

type DelayTaskHandlerFunc func(context.Context, task.DelayTask) error

func (f DelayTaskHandlerFunc) HandleDelayTask(ctx context.Context, item task.DelayTask) error {
	return f(ctx, item)
}

type SchedulerOptions struct {
	Stats *task.SaveStats
	// Concurrency 限制常驻消费中的执行及结算并发。默认 1，增大时处理器、后端和时钟等回调须并发安全。
	Concurrency       int
	BatchSize         int
	PollInterval      time.Duration
	RetryInitialDelay time.Duration
	RetryMultiplier   float64
	RetryMaxDelay     time.Duration
	RetryJitter       float64
	Handler           DelayTaskHandler
	Now               func() time.Time
	Random            func() float64
}

type waitGroupContext interface {
	context.Context
	Go(func(context.Context)) error
}

type Scheduler struct {
	stats        *task.SaveStats
	concurrency  int
	backend      task.DelayTaskBackend
	batchSize    int
	pollInterval time.Duration
	backoff      retryBackoff
	handler      DelayTaskHandler
	now          func() time.Time
}

func NewScheduler(backend task.DelayTaskBackend) *Scheduler {
	return NewSchedulerWithOptions(backend, SchedulerOptions{})
}

func NewSchedulerWithOptions(backend task.DelayTaskBackend, options SchedulerOptions) *Scheduler {
	batchSize := options.BatchSize
	if batchSize <= 0 {
		batchSize = defaultSchedulerBatchSize
	}
	pollInterval := options.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultSchedulerPollInterval
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &Scheduler{
		stats:        options.Stats,
		concurrency:  min(max(options.Concurrency, 1), batchSize),
		backend:      backend,
		batchSize:    batchSize,
		pollInterval: pollInterval,
		backoff: newRetryBackoff(options.RetryInitialDelay, options.RetryMaxDelay,
			options.RetryMultiplier, options.RetryJitter, options.Random),
		handler: options.Handler,
		now:     now,
	}
}

func (s *Scheduler) Schedule(ctx context.Context, item task.DelayTask) error {
	if s == nil || isNilFusionDependency(s.backend) {
		return ErrTaskBackendNotConfigured
	}
	return s.backend.Enqueue(ctx, item)
}

// Start 使用生命周期上下文启动后台消费循环。启动依赖缺失时返回错误，避免调用方
// 误以为延迟回写已经运行。
func (s *Scheduler) Start(ctx waitGroupContext) error {
	if s == nil || isNilFusionDependency(s.backend) {
		return ErrTaskBackendNotConfigured
	}
	if isNilFusionDependency(ctx) {
		return ErrSchedulerContextNotConfigured
	}
	return ctx.Go(func(context.Context) {
		s.run(ctx)
	})
}

// RunOnce 按调用者给定时间跨桶领取一批，按顺序结算后返回，不推进后台轮询游标。
func (s *Scheduler) RunOnce(ctx context.Context, now time.Time) (int, error) {
	if s == nil || isNilFusionDependency(s.backend) {
		return 0, ErrTaskBackendNotConfigured
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	leases, runErr := s.backend.ClaimDue(ctx, now, s.batchSize)
	s.recordPoll(len(leases), runErr)
	for _, lease := range leases {
		if err := ctx.Err(); err != nil {
			return len(leases), errors.Join(runErr, err)
		}
		if err := s.settle(ctx, lease, func() time.Time { return now }); err != nil {
			runErr = errors.Join(runErr, err)
		}
	}
	return len(leases), runErr
}

func (s *Scheduler) recordPoll(count int, err error) {
	if s.stats == nil {
		return
	}
	if count > 0 {
		s.stats.Claimed.Add(uint64(count))
	}
	if err != nil {
		s.stats.PollErrors.Add(1)
		return
	}
	// 空轮询也证明消费者仍在推进。部分领取只计有效租约，不刷新成功时间。
	s.stats.LastPollSuccess.Store(s.now().Unix())
}

func (s *Scheduler) settle(ctx context.Context, lease task.DelayTaskLease, now func() time.Time) error {
	if s.stats != nil {
		s.stats.Inflight.Add(1)
		defer s.stats.Inflight.Add(-1)
	}
	item := lease.Task
	err := s.handle(ctx, item)
	// 仅单独的续排结果表示成功。解锁失败会合并错误，必须走原有失败退避。
	if delay, changed := err.(saveFollowup); changed {
		backend, ok := s.backend.(interface {
			CompleteWithFollowup(context.Context, task.DelayTaskLease, time.Time) error
		})
		if !ok {
			err := fmt.Errorf("%w: backend cannot complete with followup", ErrSaveRequeue)
			s.recordSettlementFailure(ctx, "followup", item, err)
			return err
		}
		if err := backend.CompleteWithFollowup(ctx, lease, now().Add(time.Duration(delay))); err != nil {
			if observer, ok := s.handler.(interface{ ObserveSaveError(error) }); ok {
				observer.ObserveSaveError(err)
			}
			s.recordSettlementFailure(ctx, "followup", item, err)
			return fmt.Errorf("%w type=%s id=%v: %w", ErrSaveRequeue, item.Type, item.ID, err)
		}
		return nil
	}
	if err == nil {
		if err := s.backend.Complete(ctx, lease); err != nil {
			s.recordSettlementFailure(ctx, "complete", item, err)
			return fmt.Errorf("complete delayed task type=%s id=%v action=%s: %w", item.Type, item.ID, item.Action, err)
		}
		return nil
	}
	// 先记录处理结果。退避登记是否成功不能决定这次失败是否留下证据。
	s.recordTaskFailure(ctx, lease, err)
	retryAt := now().Add(s.backoff.delay(lease.Attempts))
	retryErr := s.backend.Retry(ctx, lease, retryAt, err)
	if errors.Is(retryErr, task.ErrLeaseLost) && !s.hasDirtyIndex() {
		// 仅无索引模式依赖失租补登记。索引模式由新持有者或 Dirty 补漏推进。
		retryAt = s.now().Add(s.backoff.delay(lease.Attempts))
		item.DueAt = retryAt
		retryErr = s.backend.Enqueue(ctx, item)
	}
	if retryErr != nil {
		s.recordSettlementFailure(ctx, "retry", item, retryErr)
		return fmt.Errorf("settle delayed task type=%s id=%v action=%s: %w",
			item.Type, item.ID, item.Action, errors.Join(err, retryErr))
	}
	return nil
}

func (s *Scheduler) hasDirtyIndex() bool {
	h, ok := s.handler.(interface{ HasDirtyIndex() bool })
	return ok && h.HasDirtyIndex()
}

func (s *Scheduler) run(ctx context.Context) {
	poll := func(ctx context.Context, limit int) ([]task.DelayTaskLease, error) {
		return s.backend.ClaimDue(ctx, s.now(), limit)
	}
	if backend, ok := s.backend.(task.PollingBackend); ok {
		poll = backend.NewPoller(s.batchSize, s.now)
	}

	// 只按空位领取。慢任务占用自己的执行位，结算结束才能补位，不缓存待执行租约。
	done := make(chan struct{}, s.concurrency)
	active := 0
	defer func() {
		for range active {
			<-done
		}
	}()
	for ctx.Err() == nil {
		if active == s.concurrency {
			<-done
			active--
			continue
		}
		for len(done) > 0 {
			<-done
			active--
		}
		leases, err := poll(ctx, s.concurrency-active)
		s.recordPoll(len(leases), err)
		// 部分领取成功时，先等本次返回的有效租约结算，再报告领取错误。
		// 正常补位没有批次屏障，也不等待其他批次的慢任务。
		var partial *sync.WaitGroup
		if err != nil && len(leases) != 0 {
			partial = new(sync.WaitGroup)
			partial.Add(len(leases))
		}
		for _, lease := range leases {
			if ctx.Err() != nil {
				return
			}
			active++
			go func() {
				defer func() { done <- struct{}{} }()
				if partial != nil {
					defer partial.Done()
				}
				_ = s.settle(ctx, lease, s.now)
			}()
		}
		if partial != nil {
			partial.Wait()
		}
		if err != nil && ctx.Err() == nil {
			txlog.WarnContext(ctx, "delay task scheduler failed", "stage", "poll", "err", err)
		}
		if err == nil && len(leases) > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(s.pollInterval):
		}
	}
}

func (s *Scheduler) handle(ctx context.Context, item task.DelayTask) error {
	if isNilFusionDependency(s.handler) {
		return ErrTaskHandlerNotConfigured
	}
	return s.handler.HandleDelayTask(ctx, item)
}
