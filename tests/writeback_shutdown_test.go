package tests

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/internal/metricstest"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/modules/writeback"
	"github.com/ngnl47/tx/storage"
	storageruntime "github.com/ngnl47/tx/storage/runtime"
)

type shutdownWriter struct {
	write func(context.Context, storage.RecordKey) error
}

func (w shutdownWriter) ApplyChangesWithOptions(ctx context.Context, _ meta.TypeSpec, key storage.RecordKey, _ change.Source, _ change.FieldNameResolver, _ change.ValueResolver, _ storage.ApplyOptions) error {
	return w.write(ctx, key)
}

// 周期写入须分散，取消后剩余根交给显式排水，无须等下一个周期。
func TestWriteBackPacesPeriodicFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Second
		writes := make(map[int64]time.Time)
		writer := shutdownWriter{write: func(_ context.Context, key storage.RecordKey) error {
			id := key.ID.(int64)
			if _, exists := writes[id]; exists {
				t.Errorf("重复刷出 %d", id)
			}
			writes[id] = time.Now()
			return nil
		}}
		rt, manager := newWriteBackRuntime(t, writer, writeback.Config{FlushInterval: interval, ShutdownFlushTimeout: interval})
		for id := int64(1); id <= 4; id++ {
			store := &runtimeTestStore{id: id}
			target := txn.NewStoreTarget(txn.NewLockey("role", 0, id), store)
			if err := rt.Call(t.Context(), runtimeTestProcedure{lock: target, store: store}); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- manager.Run(ctx, interval) }()
		time.Sleep(interval)
		synctest.Wait()
		if len(writes) != 1 || manager.Pending() != 3 {
			t.Fatal("首批集中写回", writes)
		}
		time.Sleep(interval / 2)
		synctest.Wait()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(writes) != 3 || !writes[1].Before(writes[2]) || !writes[2].Before(writes[3]) {
			t.Fatal("未分散写回", writes)
		}
		now := time.Now()
		if err := manager.Shutdown(t.Context()); err != nil || manager.Pending() != 0 || len(writes) != 4 || time.Now() != now {
			t.Fatal(err, writes)
		}
	})
}

func TestWriteBackShutdownRetriesOnlyFailedRoots(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		t.Run(map[bool]string{false: "temporary", true: "permanent"}[permanent], func(t *testing.T) {
			metricstest.ExpectIncrease(t, "tx_writeback_flush_errors_total", map[bool]int{false: 1, true: 3}[permanent])
			logs := new(recordingSlogHandler)
			txlog.SetDefault(slog.New(logs))
			t.Cleanup(func() { txlog.SetDefault(nil) })
			calls := map[int64]int{}
			failure := errors.New("mongo unavailable")
			var deadline time.Time
			writer := shutdownWriter{write: func(ctx context.Context, key storage.RecordKey) error {
				current, ok := ctx.Deadline()
				if !ok {
					t.Fatal("写入没有期限")
				}
				if deadline.IsZero() {
					deadline = current
				} else if !deadline.Equal(current) {
					t.Fatal("重试延长了总期限")
				}
				id := key.ID.(int64)
				calls[id]++
				if id == 1002 && (permanent || calls[id] < 2) {
					return failure
				}
				return nil
			}}
			runtime, manager := newWriteBackRuntime(t, writer, writeback.Config{FlushInterval: time.Millisecond, ShutdownFlushTimeout: time.Second})
			for _, id := range []int64{1001, 1002} {
				store := &runtimeTestStore{id: id}
				target := txn.NewStoreTarget(txn.NewLockey("role", 0, id), store)
				if err := runtime.Call(t.Context(), runtimeTestProcedure{lock: target, store: store}); err != nil {
					t.Fatal(err)
				}
			}
			err := manager.Shutdown(t.Context())
			records := logs.Records()
			if permanent {
				if len(records) != 1 || !recordHasStringAttr(records[0], "component", "writeback") || !strings.Contains(fmt.Sprint(recordAttrs(records[0])), "1002") {
					t.Fatalf("耗尽重试后缺少最终待写根证据 %v", records)
				}
			} else if len(records) != 0 {
				t.Fatalf("排水已恢复仍有错误日志 %v", records)
			}
			if calls[1001] != 1 {
				t.Fatalf("成功记录被重复写入: %v", calls)
			}
			if permanent {
				if !errors.Is(err, failure) || !strings.Contains(err.Error(), "1002") || calls[1002] != 3 || manager.Pending() != 1 {
					t.Fatalf("err=%v calls=%v pending=%d", err, calls, manager.Pending())
				}
			} else if err != nil || calls[1002] != 2 || manager.Pending() != 0 {
				t.Fatalf("err=%v calls=%v pending=%d", err, calls, manager.Pending())
			}
		})
	}
}

func TestWriteBackShutdownPreservesWriteErrorAtDeadline(t *testing.T) {
	failure := errors.New("record write timed out")
	calls := 0
	runtime, manager := newWriteBackRuntime(t, shutdownWriter{write: func(ctx context.Context, _ storage.RecordKey) error { calls++; <-ctx.Done(); return failure }}, writeback.Config{FlushInterval: time.Millisecond, ShutdownFlushTimeout: time.Second})
	store := &runtimeTestStore{}
	if err := runtime.Call(t.Context(), runtimeTestProcedure{lock: txn.NewStoreTarget(txn.NewLockey("role", 0, 1001), store), store: store}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	err := manager.Shutdown(ctx)
	if !errors.Is(err, failure) || !errors.Is(err, context.DeadlineExceeded) || calls != 1 || manager.Pending() != 1 {
		t.Fatalf("err=%v calls=%d pending=%d", err, calls, manager.Pending())
	}
}

// 后端整体不可用时，合并错误里的单根异常仍要能逐条定位。
func TestWriteBackPeriodicFailureEvidence(t *testing.T) {
	metricstest.ExpectIncrease(t, "tx_writeback_flush_errors_total", 3)
	var badKey txn.StoreKey
	logs := new(recordingSlogHandler)
	txlog.SetDefault(slog.New(logs))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	synctest.Test(t, func(t *testing.T) {
		backend := storage.NewBackendError(storage.BackendRedis, "save", errors.New("offline"))
		writer := shutdownWriter{write: func(_ context.Context, key storage.RecordKey) error {
			switch key.ID.(int64) {
			case 1:
				return backend
			case 2:
				return storageruntime.ErrStorageUnavailable
			default:
				return fmt.Errorf("save: %w", errors.Join(backend, errors.New("invalid document")))
			}
		}}
		rt, manager := newWriteBackRuntime(t, writer, writeback.Config{FlushInterval: time.Second, ShutdownFlushTimeout: time.Second})
		for id := int64(1); id <= 3; id++ {
			store := &runtimeTestStore{id: id}
			target := txn.NewStoreTarget(txn.NewLockey("role", 0, id), store)
			if id == 3 {
				badKey = target.Key
			}
			if err := rt.Call(t.Context(), runtimeTestProcedure{lock: target, store: store}); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- manager.Run(ctx, time.Second) }()
		time.Sleep(1800 * time.Millisecond)
		cancel()
		if err := <-done; err != nil || manager.Pending() != 3 {
			t.Fatalf("失败后未保留待写根 %d, %v", manager.Pending(), err)
		}
	})
	records := logs.Records()
	if len(records) != 1 || !recordHasStringAttr(records[0], "recordType", badKey.Type) ||
		!recordHasStringAttr(records[0], "key", badKey.Key) || !strings.Contains(fmt.Sprint(recordAttrs(records[0])), "invalid document") {
		t.Fatalf("期望仅保留混合错误的记录身份和原因，实际 %v", records)
	}
}
