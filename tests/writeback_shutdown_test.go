package tests

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/modules/writeback"
	"github.com/ngnl47/tx/storage"
)

type shutdownWriter struct {
	write func(context.Context, storage.RecordKey) error
}

func (w shutdownWriter) ApplyChangesWithOptions(ctx context.Context, _ meta.TypeSpec, key storage.RecordKey, _ change.Source, _ change.FieldNameResolver, _ change.ValueResolver, _ storage.ApplyOptions) error {
	return w.write(ctx, key)
}

func TestWriteBackShutdownRetriesOnlyFailedRoots(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		t.Run(map[bool]string{false: "temporary", true: "permanent"}[permanent], func(t *testing.T) {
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
