package fusion

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/task"
)

// DelayTaskSubmitter 登记一次根记录的延迟保存需求。登记只写进程内状态，
// 不执行外部 I/O，因此 Redis 热写成功后可以立即结束业务保存。
type DelayTaskSubmitter interface {
	Submit(meta.TypeSpec, storage.RecordKey)
}

// DelayTaskDispatcherOptions 仅用于测试和高级装配覆盖默认退避参数。
// 标准 server 运行时使用框架默认值，不要求业务配置这些细节。
type DelayTaskDispatcherOptions struct {
	RetryInitialDelay time.Duration
	RetryMultiplier   float64
	RetryMaxDelay     time.Duration
	RetryJitter       float64
	Random            func() float64
}

type pendingDelayedWrite struct {
	id        string
	seq       uint64
	save      DelayedSave
	expiresAt time.Time // 索引提示首次遇到失败轮次时才开始计时。
}

const (
	indexedPublishWindow  = 30 * time.Second
	indexedPublishTimeout = 3 * time.Second
	indexedPublishMaxWait = 8 * time.Second
)

// DelayTaskDispatcher 把 Redis 热写后的根记录登记异步发布到 Fusion 延迟任务队列。
// 无索引时持续重试。已确认 Dirty 的提示仅短时重投，剩余遗漏由 Recovery 补齐。
type DelayTaskDispatcher struct {
	// Stats 在启动前装配，发布期间不替换。
	Stats   *task.SaveStats
	queue   DelayedSaveQueue
	backoff retryBackoff

	mu      sync.Mutex
	nextSeq uint64
	pending map[string]pendingDelayedWrite
	limit   int
	stopped bool
	missed  uint64

	wake chan struct{}

	// 串行发布使用独立门闩，外部 I/O 不持有 pending 的互斥锁。
	publishGate chan struct{}
}

func NewDelayTaskDispatcher(queue DelayedSaveQueue) *DelayTaskDispatcher {
	return NewDelayTaskDispatcherWithOptions(queue, DelayTaskDispatcherOptions{})
}

func NewDelayTaskDispatcherWithOptions(queue DelayedSaveQueue, options DelayTaskDispatcherOptions) *DelayTaskDispatcher {
	return &DelayTaskDispatcher{
		queue: queue,
		backoff: newRetryBackoff(options.RetryInitialDelay, options.RetryMaxDelay,
			options.RetryMultiplier, options.RetryJitter, options.Random),
		pending:     make(map[string]pendingDelayedWrite),
		wake:        make(chan struct{}, 1),
		publishGate: make(chan struct{}, 1),
	}
}

// Submit 登记根记录。重复登记会覆盖旧代次，但不会让 pending 数量增长。
func (d *DelayTaskDispatcher) Submit(spec meta.TypeSpec, key storage.RecordKey) {
	d.submit(DelayedSave{Type: spec.Type.Ref, Key: key, RunAfter: spec.Storage.DelaySave.Duration})
}

// NewIndexedDispatcher 只接收已经确认 Dirty 的提示。短时重投沿用原始到期时间。
func NewIndexedDispatcher(queue DelayedSaveQueue) *DelayTaskDispatcher {
	d := NewDelayTaskDispatcherWithOptions(queue, DelayTaskDispatcherOptions{RetryMaxDelay: indexedPublishMaxWait})
	d.limit = 4096
	return d
}

// Publish 提交后的本地登记不做 I/O。达到上限时由同槽索引补漏。
func (d *DelayTaskDispatcher) Publish(items ...task.DelayTask) {
	for _, item := range items {
		d.submit(DelayedSave{Type: meta.TypeRef{FullName: item.Type}, Key: storage.RecordKey{ID: item.ID, ShardKey: item.ShardKey}, DueAt: item.DueAt})
	}
}

func (d *DelayTaskDispatcher) submit(save DelayedSave) {
	id := save.Task(time.Time{}).IdempotencyKey()
	var expiresAt time.Time
	d.mu.Lock()
	if d.limit > 0 {
		old, exists := d.pending[id]
		if d.stopped || (!exists && len(d.pending) >= d.limit) {
			d.missed++
			if d.Stats != nil {
				d.Stats.PublishDeferred.Add(1)
			}
			d.mu.Unlock()
			return
		}
		if !exists && d.Stats != nil {
			d.Stats.PublishPending.Store(int64(len(d.pending) + 1))
		}
		if exists && old.save.DueAt.Before(save.DueAt) {
			save.DueAt = old.save.DueAt
		}
		expiresAt = old.expiresAt
	}
	d.nextSeq++
	d.pending[id] = pendingDelayedWrite{id: id, seq: d.nextSeq, save: save, expiresAt: expiresAt}
	d.mu.Unlock()
	d.notify()
}

// Start 使用服务根生命周期启动发布循环。
func (d *DelayTaskDispatcher) Start(ctx waitGroupContext) error {
	if d == nil || isNilFusionDependency(d.queue) {
		return ErrDelayedSaveQueueNotConfigured
	}
	if isNilFusionDependency(ctx) {
		return ErrSchedulerContextNotConfigured
	}
	return ctx.Go(func(context.Context) {
		d.run(ctx)
	})
}

// Drain 没有 Dirty 保护时必须发布成功。有索引时先等实际在途发布退出，再限时尝试剩余提示。
func (d *DelayTaskDispatcher) Drain(ctx context.Context) error {
	if d == nil || isNilFusionDependency(d.queue) {
		return ErrDelayedSaveQueueNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if d.limit > 0 {
		return d.drainHints(ctx)
	}
	failures := 0
	for d.hasPending() {
		if err := ctx.Err(); err != nil {
			return d.drainContextError(err, nil)
		}
		retryAfter, err := d.runPendingOnce(ctx, &failures)
		if !d.hasPending() {
			return nil
		}
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return d.drainContextError(ctx.Err(), err)
		}
		timer := time.NewTimer(retryAfter)
		select {
		case <-ctx.Done():
			stopDelayTimer(timer)
			return d.drainContextError(ctx.Err(), err)
		case <-d.wake:
			stopDelayTimer(timer)
		case <-timer.C:
		}
	}
	return nil
}

func (d *DelayTaskDispatcher) drainHints(ctx context.Context) error {
	d.mu.Lock()
	d.stopped = true
	d.mu.Unlock()
	d.notify()
	select {
	case d.publishGate <- struct{}{}:
		defer func() { <-d.publishGate }()
	case <-ctx.Done():
		return d.drainContextError(ctx.Err(), nil)
	}
	var err error
	for d.hasPending() && err == nil {
		_, err = d.publishBatch(ctx, false)
	}
	d.mu.Lock()
	left, missed := len(d.pending), d.missed
	clear(d.pending)
	if d.Stats != nil {
		d.Stats.PublishPending.Store(0)
	}
	d.missed = 0
	d.mu.Unlock()
	if left > 0 || missed > 0 {
		txlog.WarnContext(ctx, "fusion hints deferred to dirty recovery", "pending", left, "missed", missed, "err", err)
	}
	return nil
}

func (d *DelayTaskDispatcher) drainContextError(ctxErr error, publishErr error) error {
	err := fmt.Errorf("fusion: drain delay task dispatcher with %d pending: %w", d.pendingCount(), ctxErr)
	if publishErr == nil {
		return err
	}
	return errors.Join(err, publishErr)
}

func (d *DelayTaskDispatcher) run(ctx context.Context) {
	failures := 0
	for {
		d.mu.Lock()
		stopped, idle := d.stopped, len(d.pending) == 0
		d.mu.Unlock()
		if stopped || ctx.Err() != nil {
			return
		}
		if idle {
			failures = 0
			select {
			case <-ctx.Done():
				return
			case <-d.wake:
				continue
			}
		}

		retryAfter, err := d.runPendingOnce(ctx, &failures)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		// 默认发布可以由新登记唤醒。索引路径发生断供时，新提示不能绕开退避。
		var wake <-chan struct{}
		if d.limit == 0 {
			wake = d.wake
		}
		timer := time.NewTimer(retryAfter)
		select {
		case <-ctx.Done():
			stopDelayTimer(timer)
			return
		case <-wake:
			stopDelayTimer(timer)
		case <-timer.C:
		}
	}
}

func stopDelayTimer(timer *time.Timer) {
	if timer.Stop() {
		return
	}
	select {
	case <-timer.C:
	default:
	}
}

// 在交还发布权前结算失败批次，避免排水再次发送已经超窗的提示。
func (d *DelayTaskDispatcher) runPendingOnce(ctx context.Context, failures *int) (time.Duration, error) {
	select {
	case d.publishGate <- struct{}{}:
		defer func() { <-d.publishGate }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if d.limit > 0 {
		d.mu.Lock()
		stopped := d.stopped
		d.mu.Unlock()
		if stopped {
			return 0, nil
		}
	}
	// 索引模式按退避重投。无索引模式可被每次登记唤醒，只在连续退避的首批留证。
	lastSeq, err := d.publishBatch(ctx, d.limit > 0 || *failures == 0)
	if err == nil {
		if lastSeq != 0 && *failures > 0 {
			txlog.InfoContext(ctx, "fusion delay task publish recovered", "failedBatches", *failures)
			*failures = 0
		}
		return 0, nil
	}
	if ctx.Err() != nil {
		return 0, err
	}
	*failures++
	delay := d.backoff.delay(*failures)
	if d.limit > 0 {
		d.expireHints(lastSeq, delay)
	}
	return delay, err
}

// 只在失败时检查整张有界表。批次首错也会阻塞未轮到的提示，不能让它们无限占位。
func (d *DelayTaskDispatcher) expireHints(failedSeq uint64, delay time.Duration) {
	now := time.Now()
	next := now.Add(delay)
	windowEnd := now.Add(indexedPublishWindow)
	d.mu.Lock()
	before := len(d.pending)
	for id, entry := range d.pending {
		deadline := entry.expiresAt
		if deadline.IsZero() {
			deadline = windowEnd
		}
		// 只有实际失败的代次属于重投。旧请求不能剥夺新登记的首投机会。
		if entry.seq == failedSeq {
			if due := entry.save.DueAt.Truncate(time.Millisecond); due.Before(deadline) {
				deadline = due
			}
		}
		if !next.Before(deadline) {
			delete(d.pending, id)
		} else if deadline != entry.expiresAt {
			entry.expiresAt = deadline
			d.pending[id] = entry
		}
	}
	expired := before - len(d.pending)
	if d.Stats != nil {
		d.Stats.PublishPending.Store(int64(len(d.pending)))
	}
	d.mu.Unlock()
	d.recordExpired(expired)
}

func (d *DelayTaskDispatcher) recordExpired(count int) {
	// 超窗只移交已受 Dirty 保护的提示，真实热记录过期由 Save 消费者逐条取证。
	if count > 0 && d.Stats != nil {
		d.Stats.PublishExpired.Add(uint64(count))
	}
}

// 返回最后实际尝试的代次。只跳过过期或被替换的快照不代表发布已恢复。
func (d *DelayTaskDispatcher) publishBatch(ctx context.Context, reportFailure bool) (lastSeq uint64, runErr error) {
	expired := 0
	for _, entry := range d.pendingSnapshot() {
		if err := ctx.Err(); err != nil {
			runErr = err
			break
		}
		if d.limit > 0 {
			d.mu.Lock()
			current := d.pending[entry.id].seq == entry.seq
			d.mu.Unlock()
			if !current {
				continue
			}
			if !entry.expiresAt.IsZero() && !time.Now().Before(entry.expiresAt) {
				if d.removePending(entry) {
					expired++
				}
				continue
			}
		}
		lastSeq = entry.seq
		if err := d.enqueue(ctx, entry); err != nil {
			if d.Stats != nil {
				d.Stats.PublishErrors.Add(1)
			}
			if reportFailure && runErr == nil && ctx.Err() == nil {
				if d.limit > 0 {
					txlog.WarnContext(ctx, "fusion delay task publish failed", "err", err)
				} else {
					txlog.WarnContext(ctx, "fusion delay task publish failed", "state", "backoff", "err", err)
				}
			}
			runErr = errors.Join(runErr, fmt.Errorf(
				"publish delayed task type=%s id=%v: %w",
				delayedTaskType(entry.save.Type),
				entry.save.Key.ID,
				err,
			))
			if d.limit > 0 {
				break
			}
			continue
		}
		d.removePending(entry)
	}
	d.recordExpired(expired)
	return lastSeq, runErr
}

// 单次超时只约束本地等待。调用实际返回前，发布门闩仍由本批持有。
func (d *DelayTaskDispatcher) enqueue(ctx context.Context, entry pendingDelayedWrite) error {
	if d.limit > 0 {
		deadline := time.Now().Add(indexedPublishTimeout)
		if !entry.expiresAt.IsZero() && entry.expiresAt.Before(deadline) {
			deadline = entry.expiresAt
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	return d.queue.Enqueue(ctx, entry.save)
}

func (d *DelayTaskDispatcher) pendingSnapshot() []pendingDelayedWrite {
	d.mu.Lock()
	defer d.mu.Unlock()
	size := len(d.pending)
	if d.limit > 0 {
		size = min(size, 64)
	}
	entries := make([]pendingDelayedWrite, 0, size)
	for _, entry := range d.pending {
		entries = append(entries, entry)
		if len(entries) == size {
			break
		}
	}
	return entries
}

func (d *DelayTaskDispatcher) removePending(entry pendingDelayedWrite) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	current, exists := d.pending[entry.id]
	if exists && current.seq == entry.seq {
		delete(d.pending, entry.id)
		if d.Stats != nil {
			d.Stats.PublishPending.Store(int64(len(d.pending)))
		}
		return true
	}
	return false
}

func (d *DelayTaskDispatcher) hasPending() bool {
	return d.pendingCount() > 0
}

func (d *DelayTaskDispatcher) pendingCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.pending)
}

func (d *DelayTaskDispatcher) notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}
