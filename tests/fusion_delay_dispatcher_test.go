package tests

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	"github.com/ngnl47/tx/storage/task"
)

type retryingDelayQueue struct {
	mu         sync.Mutex
	failures   int
	attempts   int
	operations []fusion.DelayedSave

	succeeded chan struct{}
}

type delayedSaveFunc func(context.Context, fusion.DelayedSave) error

func (f delayedSaveFunc) Enqueue(ctx context.Context, save fusion.DelayedSave) error {
	return f(ctx, save)
}

type blockingDelayQueue struct {
	mu         sync.Mutex
	attempts   int
	operations []fusion.DelayedSave

	// once 只发布开始通知，屏障等待不占用 mu。
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (q *blockingDelayQueue) Enqueue(ctx context.Context, operation fusion.DelayedSave) error {
	q.mu.Lock()
	q.attempts++
	q.mu.Unlock()
	q.once.Do(func() { close(q.started) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.release:
	}
	q.mu.Lock()
	q.operations = append(q.operations, operation)
	q.mu.Unlock()
	return nil
}

func (q *blockingDelayQueue) snapshot() (int, []fusion.DelayedSave) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.attempts, append([]fusion.DelayedSave(nil), q.operations...)
}

func (q *retryingDelayQueue) Enqueue(_ context.Context, operation fusion.DelayedSave) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.attempts++
	if q.failures > 0 {
		q.failures--
		return errors.New("delay task backend unavailable")
	}
	q.operations = append(q.operations, operation)
	if q.succeeded != nil {
		select {
		case q.succeeded <- struct{}{}:
		default:
		}
	}
	return nil
}

func (q *retryingDelayQueue) snapshot() (int, []fusion.DelayedSave) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.attempts, append([]fusion.DelayedSave(nil), q.operations...)
}

func (q *retryingDelayQueue) setFailures(failures int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.failures = failures
}

func startIndexedDispatcher(t *testing.T, queue fusion.DelayedSaveQueue) *fusion.DelayTaskDispatcher {
	t.Helper()
	root := lifecycle.NewWaitGroupContext(t.Context())
	t.Cleanup(func() { root.Cancel(); root.Wait() })
	d := fusion.NewIndexedDispatcher(queue)
	d.Stats = new(task.SaveStats)
	if err := d.Start(root); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestIndexedDispatcherBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := &retryingDelayQueue{failures: 10}
		d := startIndexedDispatcher(t, queue)
		due := time.Now().Add(10 * time.Minute)
		// 第 5 秒恢复。重复登记不能打断退避，也不能顺延原定回写时间。
		for second, want := range []int{1, 2, 2, 3, 3, 3, 3, 4} {
			if second > 0 {
				time.Sleep(time.Second)
			}
			if second == 5 {
				queue.setFailures(0)
			}
			if second < 7 {
				d.Publish(task.DelayTask{Type: "data.Role", ID: int64(1), Action: "save", DueAt: time.Now().Add(10 * time.Minute)})
			}
			synctest.Wait()
			if attempts, _ := queue.snapshot(); attempts != want {
				t.Fatalf("第 %d 秒累计发布 %d 次，期望 %d 次", second, attempts, want)
			}
		}
		if _, ops := queue.snapshot(); len(ops) != 1 || !ops[0].DueAt.Equal(due) || d.Stats.PublishExpired.Load() != 0 {
			t.Fatalf("闪断恢复后应仅发布首次排期 %v", ops)
		}
	})
}

func TestIndexedDispatcherRetryWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := &retryingDelayQueue{failures: 1000}
		d := startIndexedDispatcher(t, queue)
		d.Publish(task.DelayTask{Type: "data.Role", ID: int64(1), Action: "save", DueAt: time.Now().Add(10 * time.Minute)})
		synctest.Wait()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		before, _ := queue.snapshot()
		time.Sleep(time.Second)
		synctest.Wait()
		if after, _ := queue.snapshot(); after != before {
			t.Fatalf("第 31 秒仍在重投，累计请求从 %d 增至 %d", before, after)
		}
		time.Sleep(3 * time.Hour)
		synctest.Wait()
		if n, _ := queue.snapshot(); n != 6 || d.Stats.PublishPending.Load() != 0 ||
			d.Stats.PublishExpired.Load() != 1 || d.Stats.PublishErrors.Load() != 6 {
			t.Fatalf("持续断供时应在第 23 秒最后尝试，实际 %d 次，剩余 %d 条", n, d.Stats.PublishPending.Load())
		}
	})
}

func TestIndexedDispatcherBlockedBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := &retryingDelayQueue{failures: 100}
		d := startIndexedDispatcher(t, queue)
		due := time.Now().Add(10 * time.Minute)
		// 跨过单批 64 条，确保始终未首投的提示也会释放。重复登记不能续期。
		items := make([]task.DelayTask, 65)
		for i := range items {
			items[i] = task.DelayTask{Type: "data.Role", ID: int64(i + 1), DueAt: due}
		}
		d.Publish(items...)
		synctest.Wait()
		time.Sleep(20 * time.Second)
		d.Publish(items...)
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if d.Stats.PublishExpired.Load() != 65 || d.Stats.PublishPending.Load() != 0 || d.Stats.PublishDeferred.Load() != 0 {
			t.Fatalf("受阻提示未按初始窗口退出 %+v", d.Stats)
		}
		queue.setFailures(0)
		d.Publish(task.DelayTask{Type: "data.Role", ID: int64(100), DueAt: due})
		synctest.Wait()
		if n, _ := queue.snapshot(); n != 6 {
			t.Fatalf("旧提示全部超窗后，新登记绕过了退避，共 %d 次", n)
		}
		time.Sleep(7 * time.Second)
		synctest.Wait()
		if _, ops := queue.snapshot(); len(ops) != 1 || ops[0].Key.ID != int64(100) {
			t.Fatalf("恢复后仅应发布新登记 %v", ops)
		}
	})
}

func TestIndexedDispatcherAttemptDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := &blockingDelayQueue{started: make(chan struct{}), release: make(chan struct{})}
		d := startIndexedDispatcher(t, queue)
		d.Publish(task.DelayTask{Type: "data.Role", ID: int64(1), DueAt: time.Now().Add(5 * time.Second)})
		// 首投最多等待 3 秒，退避 1 秒后，重投只有 1 秒可用。
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if d.Stats.PublishErrors.Load() != 1 || d.Stats.PublishPending.Load() != 1 {
			t.Fatalf("首投应超时并等待重试 %+v", d.Stats)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		close(queue.release)
		if err := d.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n, ops := queue.snapshot(); n != 2 || len(ops) != 0 || d.Stats.PublishExpired.Load() != 1 {
			t.Fatalf("重投越过 DueAt 或排水复活了提示 %d %v", n, ops)
		}
	})
}

func TestIndexedDispatcherLateFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := &blockingDelayQueue{started: make(chan struct{}), release: make(chan struct{})}
		d := startIndexedDispatcher(t, queue)
		item := task.DelayTask{Type: "data.Role", ID: int64(1), DueAt: time.Now()}
		d.Publish(item)
		<-queue.started
		// 在途时又有新登记。两代都已到期，只有实际失败的旧代次应放弃重投。
		d.Publish(item)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		close(queue.release)
		time.Sleep(time.Second)
		synctest.Wait()
		if n, ops := queue.snapshot(); n != 2 || len(ops) != 1 || d.Stats.PublishExpired.Load() != 0 {
			t.Fatalf("旧请求超时吞掉新登记 %d %v", n, ops)
		}
	})
}

func TestIndexedDispatcherHealthyBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sent := 0
		d := startIndexedDispatcher(t, delayedSaveFunc(func(context.Context, fusion.DelayedSave) error {
			time.Sleep(time.Second)
			sent++
			return nil
		}))
		for i := 1; i <= 32; i++ {
			d.Publish(task.DelayTask{Type: "data.Role", ID: int64(i), DueAt: time.Now().Add(time.Minute)})
		}
		time.Sleep(33 * time.Second)
		synctest.Wait()
		if sent != 32 || d.Stats.PublishExpired.Load() != 0 {
			t.Fatalf("无失败的正常排队不受窗口限制，已发 %d", sent)
		}
	})
}

func TestDelayTaskDispatcherRetriesFailedPublishAndLogsError(t *testing.T) {
	queue := &retryingDelayQueue{failures: 1, succeeded: make(chan struct{}, 1)}
	handler := &recordingSlogHandler{}
	txlog.SetDefault(slog.New(handler))
	defer txlog.SetDefault(nil)

	dispatcher := fusion.NewDelayTaskDispatcherWithOptions(queue, fusion.DelayTaskDispatcherOptions{
		RetryInitialDelay: time.Millisecond,
		RetryMaxDelay:     time.Millisecond,
		RetryJitter:       0,
	})
	root := lifecycle.NewWaitGroupContext(context.Background())
	if err := dispatcher.Start(root); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	dispatcher.Submit(
		meta.TypeSpec{Type: fusionRoleType(), Storage: meta.StorageSpec{DelaySave: meta.Duration{Duration: time.Minute}}},
		storage.RecordKey{ID: int64(1001)},
	)

	select {
	case <-queue.succeeded:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not retry the failed delayed task publication")
	}
	root.Cancel()
	root.WaitDoneAndWaitGroupWait()

	attempts, operations := queue.snapshot()
	if attempts != 2 || len(operations) != 1 {
		t.Fatalf("attempts=%d operations=%#v, want one failed and one successful save publication", attempts, operations)
	}
	records := handler.Records()
	if len(records) != 2 || records[1].Level != slog.LevelInfo || records[1].Message != "fusion delay task publish recovered" {
		t.Fatalf("期望首次发布失败和恢复，实际 %#v", records)
	}
	record := records[0]
	if record.Level != slog.LevelWarn || record.Message != "fusion delay task publish failed" || !recordHasStringAttr(record, "state", "backoff") {
		t.Fatalf("log record = %#v", record)
	}
	if !recordAttrContains(record, "err", "delay task backend unavailable") {
		t.Fatalf("log attrs = %#v, want backend error", recordAttrs(record))
	}
}

func recordAttrContains(record slog.Record, key string, fragment string) bool {
	found := false
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == key && strings.Contains(attr.Value.String(), fragment) {
			found = true
			return false
		}
		return true
	})
	return found
}

func TestDelayTaskDispatcherDeduplicatesPendingRoot(t *testing.T) {
	queue := &retryingDelayQueue{succeeded: make(chan struct{}, 1)}
	dispatcher := fusion.NewDelayTaskDispatcher(queue)
	spec := meta.TypeSpec{Type: fusionRoleType(), Storage: meta.StorageSpec{DelaySave: meta.Duration{Duration: time.Minute}}}
	key := storage.RecordKey{ID: int64(1001), ShardKey: int64(7)}

	dispatcher.Submit(spec, key)
	dispatcher.Submit(spec, key)
	root := lifecycle.NewWaitGroupContext(context.Background())
	if err := dispatcher.Start(root); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	select {
	case <-queue.succeeded:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not publish the pending delayed task")
	}
	time.Sleep(10 * time.Millisecond)
	root.Cancel()
	root.WaitDoneAndWaitGroupWait()

	attempts, operations := queue.snapshot()
	if attempts != 1 || len(operations) != 1 {
		t.Fatalf("attempts=%d operations=%#v, want one deduplicated publication", attempts, operations)
	}
}

func TestDelayTaskDispatcherPublishesOnlyDelayedSave(t *testing.T) {
	queue := &retryingDelayQueue{succeeded: make(chan struct{}, 1)}
	dispatcher := fusion.NewDelayTaskDispatcher(queue)
	spec := meta.TypeSpec{
		Type: fusionRoleType(),
		Storage: meta.StorageSpec{
			DelaySave:   meta.Duration{Duration: 10 * time.Minute},
			DelayDelete: meta.Duration{Duration: 24 * time.Hour},
		},
	}
	key := storage.RecordKey{ID: int64(1001), ShardKey: int64(7)}
	dispatcher.Submit(spec, key)

	root := lifecycle.NewWaitGroupContext(context.Background())
	if err := dispatcher.Start(root); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	select {
	case <-queue.succeeded:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not publish delayed save")
	}
	root.Cancel()
	root.WaitDoneAndWaitGroupWait()

	_, operations := queue.snapshot()
	if len(operations) != 1 {
		t.Fatalf("operations = %#v, want one save", operations)
	}
	if operations[0].RunAfter != 10*time.Minute {
		t.Fatalf("save operation = %#v", operations[0])
	}
}

func TestDelayTaskDispatcherDrainRetriesUntilPendingPublished(t *testing.T) {
	queue := &retryingDelayQueue{failures: 1}
	dispatcher := fusion.NewDelayTaskDispatcherWithOptions(queue, fusion.DelayTaskDispatcherOptions{
		RetryInitialDelay: time.Millisecond,
		RetryMaxDelay:     time.Millisecond,
		RetryJitter:       0,
	})
	dispatcher.Submit(
		meta.TypeSpec{Type: fusionRoleType(), Storage: meta.StorageSpec{DelaySave: meta.Duration{Duration: time.Minute}}},
		storage.RecordKey{ID: int64(1001)},
	)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := dispatcher.Drain(ctx); err != nil {
		t.Fatalf("Drain returned error: %v", err)
	}

	attempts, operations := queue.snapshot()
	if attempts != 2 || len(operations) != 1 {
		t.Fatalf("attempts=%d operations=%#v, want one failed and one successful save publication", attempts, operations)
	}
}

func TestDelayTaskDispatcherDrainTimeoutKeepsPendingForNextDrain(t *testing.T) {
	queue := &retryingDelayQueue{failures: 1000}
	dispatcher := fusion.NewDelayTaskDispatcherWithOptions(queue, fusion.DelayTaskDispatcherOptions{
		RetryInitialDelay: time.Millisecond,
		RetryMaxDelay:     time.Millisecond,
		RetryJitter:       0,
	})
	dispatcher.Submit(
		meta.TypeSpec{Type: fusionRoleType(), Storage: meta.StorageSpec{DelaySave: meta.Duration{Duration: time.Minute}}},
		storage.RecordKey{ID: int64(1001)},
	)

	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	err := dispatcher.Drain(timeoutCtx)
	timeoutCancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Drain error = %v, want context deadline exceeded", err)
	}

	queue.setFailures(0)
	retryCtx, retryCancel := context.WithTimeout(context.Background(), time.Second)
	defer retryCancel()
	if err := dispatcher.Drain(retryCtx); err != nil {
		t.Fatalf("second Drain returned error: %v", err)
	}
	_, operations := queue.snapshot()
	if len(operations) != 1 {
		t.Fatalf("operations=%#v, want retained pending save to be published", operations)
	}
}

func TestDelayTaskDispatcherDrainDoesNotDuplicateBackgroundPublish(t *testing.T) {
	queue := &blockingDelayQueue{started: make(chan struct{}), release: make(chan struct{})}
	dispatcher := fusion.NewDelayTaskDispatcher(queue)
	dispatcher.Submit(
		meta.TypeSpec{Type: fusionRoleType(), Storage: meta.StorageSpec{DelaySave: meta.Duration{Duration: time.Minute}}},
		storage.RecordKey{ID: int64(1001)},
	)
	root := lifecycle.NewWaitGroupContext(context.Background())
	if err := dispatcher.Start(root); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	select {
	case <-queue.started:
	case <-time.After(time.Second):
		t.Fatal("background publisher did not start")
	}

	drained := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		drained <- dispatcher.Drain(ctx)
	}()
	close(queue.release)
	if err := <-drained; err != nil {
		t.Fatalf("Drain returned error: %v", err)
	}
	root.Cancel()
	root.WaitDoneAndWaitGroupWait()

	attempts, operations := queue.snapshot()
	if attempts != 1 || len(operations) != 1 {
		t.Fatalf("attempts=%d operations=%#v, want one serialized publication", attempts, operations)
	}
}
