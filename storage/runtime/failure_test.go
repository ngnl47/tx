package runtime

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txredis "github.com/ngnl47/tx/storage/redis"
	"github.com/ngnl47/tx/storage/task"
	"github.com/ngnl47/tx/storage/task/memory"
)

func TestFusionSharedBackendFailureCycle(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	rt := New(t.Context())
	handler := healthAwareDelayHandler{storage: rt, next: fusion.DelayTaskHandlerFunc(func(context.Context, task.DelayTask) error {
		return storage.NewBackendError(storage.BackendMongo, "replace", errors.New("offline"))
	})}
	s := fusion.NewSchedulerWithOptions(memory.NewBackend(), fusion.SchedulerOptions{Handler: handler})
	at := time.Now()
	run := func(id int64) {
		t.Helper()
		if err := s.Schedule(t.Context(), task.DelayTask{Type: "role", Action: "save", ID: id, DueAt: at}); err != nil {
			t.Fatal(err)
		}
		if n, err := s.RunOnce(t.Context(), at); err != nil || n != 1 {
			t.Fatal(n, err)
		}
	}
	run(1)
	old := rt.backendHealthGeneration(storage.BackendMongo)
	run(2)
	rt.recoverBackendHealth(storage.BackendMongo, old)
	if !rt.AdmissionBlocked(storage.BackendMongo) || rt.AdmissionBlocked(storage.BackendRedis) {
		t.Fatal("旧探测不能解除 Mongo 阻断，Redis 应独立")
	}
	run(3)
	rt.recoverBackendHealth(storage.BackendMongo, rt.backendHealthGeneration(storage.BackendMongo))
	if rt.AdmissionBlocked(storage.BackendMongo) {
		t.Fatal("新探测应解除 Mongo 阻断")
	}
	run(4)
	got := output.String()
	if strings.Count(got, "storage backend became unavailable") != 2 || strings.Count(got, "storage backend recovered") != 1 || strings.Count(got, "\n") != 3 {
		t.Fatalf("共享后端不应按记录重复上报，旧探测不能恢复 %s", got)
	}
}

// 已被业务故障阻断时，低频探测仍能提供当前失败原因。
func TestStorageProbeReportsEachFailure(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	rt := New(t.Context())
	rt.observeStorageError(storage.NewBackendError(storage.BackendRedis, "write", errors.New("offline")))
	for range 2 {
		if err := rt.ProbeBackend(t.Context(), storage.BackendRedis); err == nil {
			t.Fatal("没有 Redis 连接，探测应失败")
		}
	}
	got := output.String()
	if strings.Count(got, "storage backend became unavailable") != 1 || strings.Count(got, "redis clients are not configured") != 2 || strings.Count(got, "\n") != 3 {
		t.Fatalf("业务首次阻断和后续探测应各自留证 %s", got)
	}
}

func TestFusionContentionUsesMetrics(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	rt := New(t.Context())
	stats := new(task.SaveStats)
	rt.indexed = &indexedRedis{stats: stats}
	ctx := t.Context()
	at := time.Now()
	h := healthAwareDelayHandler{storage: rt, next: fusion.DelayTaskHandlerFunc(func(_ context.Context, item task.DelayTask) error {
		if item.ID == int64(1) {
			return txredis.ErrRecordLockTimeout
		}
		return txmongo.ErrVersionConflict
	})}
	s := fusion.NewSchedulerWithOptions(memory.NewBackend(), fusion.SchedulerOptions{Handler: h, Stats: stats})
	for _, id := range []int64{1, 2} {
		if err := s.Schedule(ctx, task.DelayTask{ID: id, Type: "role", Action: "save", DueAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	for round := range 3 {
		if n, err := s.RunOnce(ctx, at.Add(time.Duration(round)*time.Hour)); n != 2 || err != nil {
			t.Fatal(n, err)
		}
	}
	if output.Len() != 0 || stats.HandlerErrors.Load() != 6 || stats.LockTimeouts.Load() != 3 || stats.VersionConflicts.Load() != 3 || rt.AdmissionBlocked(storage.BackendRedis) || rt.AdmissionBlocked(storage.BackendMongo) {
		t.Fatalf("竞争应单独计数且不影响准入和日志 %s %+v", output.String(), stats)
	}
}

// 回写读取 Mongo 版本与 Redis 热快照的结果可以合并。准入只解释共享故障。
func TestFusionSharedFailureKeepsRecordEvidence(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	ctx := t.Context()
	rt := New(ctx)
	rt.indexed = &indexedRedis{stats: new(task.SaveStats)}
	offline := storage.NewBackendError(storage.BackendMongo, "read version", errors.New("offline"))
	rt.observeStorageError(offline)
	output.Reset()
	h := healthAwareDelayHandler{storage: rt, next: fusion.DelayTaskHandlerFunc(func(_ context.Context, item task.DelayTask) error {
		if item.ID == int64(1) {
			return errors.Join(offline, offline)
		}
		return errors.Join(errors.Join(offline, txredis.ErrOrphanedRecord), offline)
	})}
	s := fusion.NewSchedulerWithOptions(memory.NewBackend(), fusion.SchedulerOptions{Stats: rt.FusionStats(), Handler: h})
	at := time.Now()
	for _, id := range []int64{1, 2} {
		if err := s.Schedule(ctx, task.DelayTask{Type: "role", ID: id, Action: "save", DueAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.RunOnce(ctx, at); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	got := output.String()
	if strings.Count(got, "\n") != 1 || !strings.Contains(got, `"taskID":2`) || !strings.Contains(got, txredis.ErrOrphanedRecord.Error()) || rt.FusionStats().HandlerErrors.Load() != 2 {
		t.Fatalf("同一后端的重复故障只计数，独立坏记录应可定位 %s", got)
	}
}
