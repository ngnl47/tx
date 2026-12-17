package tests

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/ngnl47/tx/storage/task"
	"github.com/ngnl47/tx/storage/task/memory"
)

// 第一条版本读取响应超时，第二条条件写收到取消后仍需等待驱动真正返回。
type slowSaveMongo struct {
	release       chan struct{}
	reads, writes int
	writeTimeout  error
}

func (m *slowSaveMongo) ReadDocumentVersion(ctx context.Context, _ meta.TypeSpec, key storage.RecordKey) (storage.DocumentVersion, error) {
	m.reads++
	if key.ID == int64(1) {
		<-ctx.Done()
	}
	return storage.DocumentVersion{Exists: true}, nil
}

func (m *slowSaveMongo) ReplaceDocumentAtVersion(ctx context.Context, _ meta.TypeSpec, _ storage.RecordKey, _ map[string]any, _ storage.DocumentVersion) error {
	m.writes++
	<-ctx.Done()
	m.writeTimeout = ctx.Err()
	<-m.release
	return nil
}

type saveDeadlineStore struct {
	fusion.IndexedStore
	loads, confirms int
}

func (s *saveDeadlineStore) LoadDirty(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock) (map[string]any, string, error) {
	s.loads++
	return map[string]any{"name": "dirty"}, "1", nil
}

func (s *saveDeadlineStore) Confirm(context.Context, meta.TypeSpec, storage.RecordKey, storage.RecordLock, string) (bool, error) {
	s.confirms++
	return true, nil
}

func TestFusionSaveDeadlineAndDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := lifecycle.NewWaitGroupContext(t.Context())
		mongo := &slowSaveMongo{release: make(chan struct{})}
		defer func() { ctx.Cancel(); close(mongo.release); ctx.Wait() }()
		store := new(saveDeadlineStore)
		types := meta.NewRegistry()
		role := fusionRoot("deadline", "Role", 1)
		if err := types.RegisterType(role.spec); err != nil {
			t.Fatal(err)
		}
		lock := new(recordingRecordLock)
		locker := &recordingRecordLocker{lock: lock}
		handler := fusion.NewDelayTaskHandlerWithOptions(types, nil, mongo, fusion.DelayTaskHandlerOptions{
			Indexed: fusion.IndexedStores{"main": store}, RedisLocker: locker,
		})
		stats := new(task.SaveStats)
		backend := memory.NewBackend()
		worker := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{
			Handler: handler, Stats: stats, Concurrency: 1, BatchSize: 1, PollInterval: time.Hour,
		})
		for id := int64(1); id <= 3; id++ {
			if err := worker.Schedule(ctx, task.DelayTask{Type: "data.Role", ID: id, Action: "save", DueAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
		}
		if err := worker.Start(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// 无调用方期限时，慢读也必须在记录锁到期前退出，下一条才能占用唯一执行位。
		const lockTTL = 10 * time.Second
		time.Sleep(lockTTL - time.Millisecond)
		synctest.Wait()
		if mongo.reads != 2 || mongo.writes != 1 || store.loads != 1 || lock.unlocks != 1 || stats.Claimed.Load() != 2 {
			t.Fatalf("慢读后未停止或未补位 reads=%d writes=%d loads=%d unlocks=%d claimed=%d", mongo.reads, mongo.writes, store.loads, lock.unlocks, stats.Claimed.Load())
		}
		time.Sleep(lockTTL)
		synctest.Wait()
		if mongo.writeTimeout != context.DeadlineExceeded || stats.Inflight.Load() != 1 || lock.unlocks != 1 || mongo.reads != 2 {
			t.Fatal("慢写未按期收到取消，或实际退出前已释放锁或执行位", mongo.writeTimeout)
		}
		wait, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := ctx.CancelAndWait(wait); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("排水未等待实际返回", err)
		}
		mongo.release <- struct{}{}
		if err := ctx.CancelAndWait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if stats.Inflight.Load() != 0 || store.confirms != 0 || lock.unlocks != 2 || stats.Claimed.Load() != 2 {
			t.Fatal("迟到清脏、锁未释放或关闭后仍在领取", stats, store, lock)
		}
		got, err := backend.ClaimDue(t.Context(), time.Now(), 3)
		if err != nil || len(got) != 2 || got[0].Task.ID != int64(3) || got[1].Task.ID != int64(1) || got[1].Attempts != 2 {
			t.Fatal("慢读未退避或关闭后领取了第三条", got, err)
		}
	})
}

// 版本读取和热快照各自都没有耗尽锁期，合计已超时。
type slowSaveSnapshot struct{}

func (slowSaveSnapshot) LoadDocument(context.Context, meta.TypeSpec, storage.RecordKey, ...string) (map[string]any, bool, error) {
	time.Sleep(5 * time.Second)
	return map[string]any{"name": "late"}, true, nil
}

func TestFusionSaveSharedDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		types := meta.NewRegistry()
		if err := types.RegisterType(meta.TypeSpec{Type: meta.Type{Ref: meta.TypeRef{FullName: "data.Role"}}}); err != nil {
			t.Fatal(err)
		}
		mongo := &recordingDocumentReplacer{readVersion: func() { time.Sleep(6 * time.Second) }}
		lock := new(recordingRecordLock)
		handler := fusion.NewDelayTaskHandler(types, slowSaveSnapshot{}, mongo, &recordingRecordLocker{lock: lock})
		err := handler.HandleDelayTask(t.Context(), task.DelayTask{Type: "data.Role", ID: int64(1), Action: "save"})
		if !errors.Is(err, context.DeadlineExceeded) || mongo.calls != 0 || lock.unlocks != 1 {
			t.Fatal("无索引回写不得在快照迟到后发起条件写", err, mongo.calls, lock.unlocks)
		}
	})
}

func TestIndexedSaveLateMongoSuccess(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:deadline:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	store := fusionStore(t, client, prefix)
	lock := lockFusionRoot(t, c, role)
	item, err := store.Create(ctx, role.spec, role.key, map[string]any{"roleId": 1001, "name": "written"}, lock)
	if err != nil {
		t.Fatal(err)
	}
	if err = lock.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	// Mongo 已实际落盘，但驱动迟至操作预算耗尽才报告成功。
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	late := integrationRedisMutatingDocumentReplacer{delegate: mongo, after: func(op context.Context) error {
		end, ok := op.Deadline()
		callerEnd, _ := attempt.Deadline()
		if !ok || !end.Before(callerEnd) {
			t.Error("未为调用方保留收尾时间")
		}
		<-op.Done()
		return nil
	}}
	opts := fusion.DelayTaskHandlerOptions{Indexed: fusion.IndexedStores{"main": store}, RedisLocker: mustRedisAdapter(t, client)}
	handler := fusion.NewDelayTaskHandlerWithOptions(types, nil, late, opts)
	err = handler.HandleDelayTask(attempt, item)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("未报告回写超时 %v", err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
		t.Fatal("迟到结果误清脏", n, err)
	}
	if n, err := c.Exists(ctx, key+"@lock").Result(); err != nil || n != 0 {
		t.Fatal("记录锁未释放", n, err)
	}
	if doc, ok, err := mongo.LoadDocument(ctx, role.spec, role.key); err != nil || !ok || doc["name"] != "written" {
		t.Fatal("缺少已写入的 Mongo 证据", doc, err)
	}
	if err := fusion.NewDelayTaskHandlerWithOptions(types, nil, mongo, opts).HandleDelayTask(ctx, item); err != nil {
		t.Fatal(err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 0 {
		t.Fatal("重新读取基线后未清脏", n, err)
	}
}
