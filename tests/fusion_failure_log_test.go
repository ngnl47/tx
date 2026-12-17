package tests

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	txredis "github.com/ngnl47/tx/storage/redis"
	"github.com/ngnl47/tx/storage/task"
	"github.com/ngnl47/tx/storage/task/memory"
)

func captureFusionLogs(t *testing.T) *recordingSlogHandler {
	t.Helper()
	logs := new(recordingSlogHandler)
	txlog.SetDefault(slog.New(logs))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	return logs
}

func checkWarnings(t *testing.T, logs *recordingSlogHandler, stage string, count int) {
	t.Helper()
	got := logs.Records()
	if len(got) != count {
		t.Fatalf("%s 应记录 %d 次失败，实际 %d", stage, count, len(got))
	}
	for _, r := range got {
		if r.Level != slog.LevelWarn || !recordHasStringAttr(r, "stage", stage) {
			t.Fatalf("期望阶段 %s 的警告，实际 %#v", stage, r)
		}
	}
}

func TestFusionPublicationFailureCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureFusionLogs(t)
		var calls int
		d := startIndexedDispatcher(t, delayedSaveFunc(func(context.Context, fusion.DelayedSave) error {
			calls++
			switch calls {
			case 4:
				return errors.New("permission denied")
			case 5:
				return nil
			}
			return errors.New("offline")
		}))
		send := func(id int64, delay time.Duration) {
			d.Publish(task.DelayTask{Type: "data.Role", ID: id, DueAt: time.Now().Add(delay)})
			synctest.Wait()
		}
		// 即将到期的提示会退出本机重试，空闲不证明 Save 恢复。
		for _, id := range []int64{1, 2} {
			send(id, time.Millisecond)
			time.Sleep(time.Second)
			synctest.Wait()
		}
		send(3, time.Minute)
		time.Sleep(time.Second)
		synctest.Wait()
		if got := logs.Records(); len(got) != 4 || !recordAttrContains(got[3], "err", "permission denied") {
			t.Errorf("失败批次应保留变化的错误，实际 %d 条", len(got))
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		send(4, time.Minute)
		if d.Stats.PublishExpired.Load() != 2 || d.Stats.PublishErrors.Load() != 5 || d.Stats.PublishPending.Load() != 1 {
			t.Fatal("窗口过期、失败计数或重投次数变化")
		}
		got := logs.Records()
		if len(got) != 6 || got[4].Message != "fusion delay task publish recovered" || got[5].Level != slog.LevelWarn {
			t.Fatalf("只有实际重投成功才能报告恢复，实际 %d 条", len(got))
		}
	})
}

func TestFusionLegacyPublicationHasOneWarningForRepeatedWakeups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureFusionLogs(t)
		ctx := lifecycle.NewWaitGroupContext(t.Context())
		defer func() { ctx.Cancel(); ctx.Wait() }()
		d := fusion.NewDelayTaskDispatcher(delayedSaveFunc(func(context.Context, fusion.DelayedSave) error {
			return errors.New("offline")
		}))
		d.Stats = new(task.SaveStats)
		if err := d.Start(ctx); err != nil {
			t.Fatal(err)
		}
		for i := range 5 {
			d.Publish(task.DelayTask{Type: "role", ID: int64(i + 1), DueAt: time.Now().Add(time.Minute)})
			synctest.Wait()
		}
		if n := d.Stats.PublishErrors.Load(); n < 15 || len(logs.Records()) != 1 {
			t.Fatalf("无索引模式必须保留每次失败计数，抑制逐次唤醒日志，实际失败 %d 日志 %d", n, len(logs.Records()))
		}
	})
}

type logPollBackend struct {
	task.DelayTaskBackend
	round int
}

func (b *logPollBackend) ClaimDue(context.Context, time.Time, int) ([]task.DelayTaskLease, error) {
	b.round++
	if b.round <= 3 || b.round == 6 {
		return nil, storage.NewBackendError(storage.BackendRedis, "poll", errors.New("offline"))
	}
	return nil, nil
}

func TestFusionPollingFailureCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureFusionLogs(t)
		ctx := lifecycle.NewWaitGroupContext(t.Context())
		defer func() { ctx.Cancel(); ctx.Wait() }()
		backend := new(logPollBackend)
		stats := new(task.SaveStats)
		s := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Stats: stats})
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if stats.PollErrors.Load() != 4 || stats.LastPollSuccess.Load() != time.Now().Unix()-1 {
			t.Fatal("轮询失败计数或最后成功时间错误")
		}
		checkWarnings(t, logs, "poll", 4)
	})
}

type logRepairSource struct {
	empty, failed, pageError bool
	calls                    int
}

func (*logRepairSource) NextDirtyBlock(context.Context, int) (int, error) { return 0, nil }
func (s *logRepairSource) DirtyPage(context.Context, int, string, time.Time, int) ([]task.DelayTask, string, error) {
	if s.pageError && !s.empty {
		return []task.DelayTask{{Type: "data.Role", ID: int64(42)}, {Type: "data.Role", ID: int64(43)}}, "", errors.New("dirty page partially invalid")
	}
	if s.pageError {
		return nil, "", errors.New("dirty page unavailable")
	}
	if s.empty {
		return nil, "", nil
	}
	return []task.DelayTask{{Type: "data.Role", ID: int64(42)}}, "", nil
}
func (s *logRepairSource) EnqueueMissing(context.Context, task.DelayTask) error {
	s.calls++
	if s.pageError && s.failed {
		return errors.New("invalid repair payload")
	}
	if s.failed {
		return storage.NewBackendError(storage.BackendRedis, "repair", errors.New("offline"))
	}
	return nil
}

func TestFusionRepairFailureCycle(t *testing.T) {
	logs := captureFusionLogs(t)
	src := &logRepairSource{failed: true}
	r := &fusion.Recovery{Source: src, Save: src, Stats: new(task.SaveStats)}
	for _, empty := range []bool{false, false, true, false} {
		src.empty = empty
		if err := r.RunOnce(t.Context(), time.Now()); (err == nil) != empty {
			t.Fatal("补登记的错误返回发生变化", err)
		}
	}
	if len(logs.Records()) != 3 || src.calls != 3 {
		t.Fatalf("空页不能证明补登记恢复，调用 %d，日志 %d", src.calls, len(logs.Records()))
	}
	for _, failed := range []bool{false, false, true} {
		src.failed = failed
		if err := r.RunOnce(t.Context(), time.Now()); (err != nil) != failed {
			t.Fatal("补登记的错误返回发生变化", err)
		}
	}
	checkWarnings(t, logs, "repair", 4)
}

func TestFusionPageFailureCycle(t *testing.T) {
	logs := captureFusionLogs(t)
	src := &logRepairSource{empty: true}
	r := &fusion.Recovery{Source: src, Save: src, Stats: new(task.SaveStats)}
	for _, failed := range []bool{true, true, false, false, true} {
		src.pageError = failed
		if err := r.RunOnce(t.Context(), time.Now()); (err != nil) != failed {
			t.Fatal("读取 Dirty 的错误返回发生变化", err)
		}
	}
	if r.Stats.PagesOK.Load() != 2 || r.Stats.PageErrors.Load() != 3 || src.calls != 0 {
		t.Fatal("读页成功、失败或补登记次数错误")
	}
	checkWarnings(t, logs, "page", 3)
}

func TestFusionPartialPageReportsReadAndRepairSeparately(t *testing.T) {
	logs := captureFusionLogs(t)
	src := &logRepairSource{pageError: true, failed: true}
	r := &fusion.Recovery{Source: src, Save: src}
	err := r.RunOnce(t.Context(), time.Now())
	got := logs.Records()
	if err == nil || src.calls != 2 || len(got) != 3 || !recordHasStringAttr(got[0], "stage", "page") || !recordHasStringAttr(got[1], "stage", "repair") || !recordHasInt64Attr(got[1], "taskID", 42) || !recordHasInt64Attr(got[2], "taskID", 43) {
		t.Fatalf("局部坏页和每条无效补登记都应可定位，调用 %d 日志 %d 错误 %v", src.calls, len(got), err)
	}
}

func TestFusionBadRecordsKeepIdentity(t *testing.T) {
	logs := captureFusionLogs(t)
	backend := memory.NewBackend()
	s := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Handler: fusion.DelayTaskHandlerFunc(func(context.Context, task.DelayTask) error {
		return errors.New("invalid document")
	})})
	at := time.Now()
	for _, id := range []string{"a", "b"} {
		if err := s.Schedule(t.Context(), task.DelayTask{Type: "role", ID: id, Action: "save", DueAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.RunOnce(t.Context(), at); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	got := logs.Records()
	if len(got) != 2 || !(recordHasStringAttr(got[0], "taskID", "a") && recordHasStringAttr(got[1], "taskID", "b") ||
		recordHasStringAttr(got[0], "taskID", "b") && recordHasStringAttr(got[1], "taskID", "a")) {
		t.Fatalf("两条坏记录各保留首次身份，实际 %d 条", len(got))
	}
}

// 前一条 Complete 已经开始，下一条先失败。迟到成功和空轮询都不能推断服务恢复。
type logSettleBackend struct {
	task.DelayTaskBackend
	next    int
	unblock chan struct{}
}

func (b *logSettleBackend) ClaimDue(context.Context, time.Time, int) ([]task.DelayTaskLease, error) {
	b.next++
	if b.next%2 == 0 {
		return nil, nil
	}
	return []task.DelayTaskLease{{Task: task.DelayTask{Type: "role", Action: "save", ID: int64(b.next)}, Attempts: 1}}, nil
}

func (b *logSettleBackend) Complete(_ context.Context, lease task.DelayTaskLease) error {
	switch lease.Task.ID.(int64) {
	case 1:
		<-b.unblock
		return nil
	case 7:
		return nil
	default:
		return storage.NewBackendError(storage.BackendRedis, "complete", errors.New("offline"))
	}
}

func TestFusionConcurrentSettlementFailureCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureFusionLogs(t)
		ctx := lifecycle.NewWaitGroupContext(t.Context())
		defer func() { ctx.Cancel(); ctx.Wait() }()
		b := &logSettleBackend{unblock: make(chan struct{})}
		s := fusion.NewSchedulerWithOptions(b, fusion.SchedulerOptions{Concurrency: 3, Handler: fusion.DelayTaskHandlerFunc(func(context.Context, task.DelayTask) error { return nil })})
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		close(b.unblock)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if len(logs.Records()) != 2 {
			t.Errorf("两个不同时间的结算错误应保留，实际 %d", len(logs.Records()))
		}
		time.Sleep(2*time.Second + time.Millisecond)
		synctest.Wait()
		if got := logs.Records(); len(got) != 3 || got[2].Level != slog.LevelError || !recordHasStringAttr(got[2], "stage", "complete") {
			t.Fatalf("三次失败分别留证，成功结算不能推断服务恢复，实际 %d 条", len(got))
		}
	})
}

// 独立调度器没有运行时健康闸门，后端分类本身不能证明已有组件记录了故障。
func TestFusionStandaloneBackendLogsRetryCause(t *testing.T) {
	logs := captureFusionLogs(t)
	at := time.Now()
	cause := errors.New("offline")
	s := fusion.NewSchedulerWithOptions(memory.NewBackend(), fusion.SchedulerOptions{Handler: fusion.DelayTaskHandlerFunc(func(context.Context, task.DelayTask) error {
		return storage.NewBackendError(storage.BackendMongo, "replace", cause)
	})})
	if err := s.Schedule(t.Context(), task.DelayTask{Type: "role", ID: "a", Action: "save", DueAt: at}); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if n, err := s.RunOnce(t.Context(), at.Add(time.Duration(i)*time.Hour)); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		cause = errors.New("permission denied")
	}
	if got := logs.Records(); len(got) != 2 || !recordAttrContains(got[0], "err", "offline") || !recordAttrContains(got[1], "err", "permission denied") {
		t.Fatalf("独立处理器应保留重试时变化的原因，实际 %d 条", len(got))
	}
}

// 一轮内处理异常、共享后端结算错误交错，后者只计数，不能挤掉需逐条处置的记录。
func TestFusionTaskFailureBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureFusionLogs(t)
		b := &partialDelayTaskBackend{completeErrors: make(map[string]error)}
		offline := storage.NewBackendError(storage.BackendRedis, "complete", errors.New("offline"))
		for i := range 100 {
			id := strconv.Itoa(i)
			if i%2 == 1 {
				b.completeErrors[id] = offline
			}
			b.leases = append(b.leases, task.DelayTaskLease{Task: task.DelayTask{Type: "role", ID: id, Action: "save"}, Attempts: 1})
		}
		stats := new(task.SaveStats)
		s := fusion.NewSchedulerWithOptions(b, fusion.SchedulerOptions{Stats: stats, Handler: fusion.DelayTaskHandlerFunc(func(_ context.Context, item task.DelayTask) error {
			if b.completeErrors[item.ID.(string)] != nil {
				return nil
			}
			return txredis.ErrOrphanedRecord
		})})
		n, err := s.RunOnce(t.Context(), time.Now())
		if n != 100 || !errors.Is(err, offline) || stats.HandlerErrors.Load() != 50 || stats.CompleteErrors.Load() != 50 || len(b.retried) != 50 || len(b.completed) != 50 {
			t.Fatalf("不能依赖自定义后端为调度器计数，领取 %d 完成失败 %d", n, stats.CompleteErrors.Load())
		}
		got := logs.Records()
		if len(got) != 50 {
			t.Fatalf("应完整保留 50 条残缺记录，实际 %d 条", len(got))
		}
		for i, r := range got {
			if !recordHasStringAttr(r, "taskID", strconv.Itoa(2*i)) || !recordAttrContains(r, "err", txredis.ErrOrphanedRecord.Error()) {
				t.Fatalf("残缺记录取证不完整 %v", recordAttrs(r))
			}
		}
	})
}

// 模拟存储闸门已经认领一个共享错误，仍需逐条保留首次插入的核查信息。
type firstInsertHandler struct{ *fusion.StorageTaskHandler }

func (firstInsertHandler) ReportTaskFailure(err error) bool {
	_, ok := storage.BackendFromError(err)
	return ok
}

type firstInsertMongo struct{ err error }

func (firstInsertMongo) ReadDocumentVersion(context.Context, meta.TypeSpec, storage.RecordKey) (storage.DocumentVersion, error) {
	return storage.DocumentVersion{}, nil
}
func (m firstInsertMongo) ReplaceDocumentAtVersion(context.Context, meta.TypeSpec, storage.RecordKey, map[string]any, storage.DocumentVersion) error {
	return m.err
}

type lostConfirmStore struct{ saveDeadlineStore }

func (*lostConfirmStore) Confirm(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock, string) (bool, error) {
	return false, txredis.ErrRecordLockLost
}

func TestFusionFirstInsertEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, stage, revision string
		indexed               bool
	}{
		{"insert", "insert", "1", true},
		{"confirm", "confirm", "1", true},
		{"unindexed", "insert", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureFusionLogs(t)
				types := meta.NewRegistry()
				spec := fusionRoot("verify", "Role", 1).spec
				opts := fusion.DelayTaskHandlerOptions{RedisLocker: &recordingRecordLocker{lock: new(recordingRecordLock)}}
				var loader storage.DocumentLoader
				if tc.indexed {
					opts.Indexed = fusion.IndexedStores{"main": new(lostConfirmStore)}
				} else {
					spec.Storage.DelayDelete.Duration = 0
					loader = &recordingDocumentLoader{doc: map[string]any{"level": 10}, exists: true}
				}
				if err := types.RegisterType(spec); err != nil {
					t.Fatal(err)
				}
				mongo := firstInsertMongo{}
				if tc.stage == "insert" {
					mongo.err = storage.NewBackendError(storage.BackendMongo, "insert", errors.New("offline"))
				}
				handler := firstInsertHandler{fusion.NewDelayTaskHandlerWithOptions(types, loader, mongo, opts)}
				retryErr := errors.New("retry unavailable")
				b := &partialDelayTaskBackend{retryErrors: map[string]error{"7": retryErr}}
				for id := int64(1); id <= 7; id++ {
					b.leases = append(b.leases, task.DelayTaskLease{Task: task.DelayTask{Type: "data.Role", ID: id, Action: "save"}, Attempts: 2, Token: "lease"})
				}
				stats := new(task.SaveStats)
				s := fusion.NewSchedulerWithOptions(b, fusion.SchedulerOptions{Stats: stats, Handler: handler})
				n, err := s.RunOnce(t.Context(), time.Now())
				if !errors.Is(err, retryErr) || n != 7 || len(b.retried) != 7 || stats.HandlerErrors.Load() != 7 {
					t.Fatal("原退避、返回值或处理计数变化", n, err)
				}
				var evidence []slog.Record
				for _, r := range logs.Records() {
					if r.Message == "fusion first insert requires verification" {
						evidence = append(evidence, r)
					}
				}
				if len(evidence) != 7 || len(logs.Records()) != 8 {
					t.Fatalf("7 条首次插入异常须逐条可核查，核查日志 %d 条，全部日志 %d 条", len(evidence), len(logs.Records()))
				}
				for i, r := range evidence {
					if r.Level != slog.LevelError || !recordHasStringAttr(r, "stage", tc.stage) ||
						!recordHasStringAttr(r, "taskType", "data.Role") || !recordHasInt64Attr(r, "taskID", int64(i+1)) ||
						!recordHasInt64Attr(r, "attempts", 2) || !recordHasStringAttr(r, "revision", tc.revision) {
						t.Fatalf("核查信息缺失 %v", recordAttrs(r))
					}
				}
			})
		})
	}
}
