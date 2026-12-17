package tests

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/storage"
	storageconfig "github.com/ngnl47/tx/storage/config"
	"github.com/ngnl47/tx/storage/fusion"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txmongodriver "github.com/ngnl47/tx/storage/mongo/mongodriver"
	txredis "github.com/ngnl47/tx/storage/redis"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	storageruntime "github.com/ngnl47/tx/storage/runtime"
	"github.com/ngnl47/tx/storage/task"
	taskredis "github.com/ngnl47/tx/storage/task/redis"
	redis "github.com/redis/go-redis/v9"
)

func TestRedisDelayTaskAcrossTimeZones(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf("tx:save:tz:%d", time.Now().UnixNano())
	bucket := testSaveBucket(t, c, prefix, 0, 1)
	opts := taskredis.Options{Prefix: prefix, BucketCount: 1, LeaseTimeout: 30 * time.Second}
	writer := taskredis.NewBackend(txgoredis.NewClient(c), opts)
	worker := taskredis.NewBackend(txgoredis.NewClient(c), opts)

	// 柏林 01:55 登记，跨夏令时跳时，十分钟后为柏林 03:05、伦敦 02:05。
	start := time.Date(2026, time.March, 29, 1, 55, 0, 123456789, berlin)
	item := fusion.DelayedSave{
		Type: meta.TypeRef{FullName: "data.Role"}, Key: storage.RecordKey{ID: int64(1001)}, RunAfter: 10 * time.Minute,
	}.Task(start)
	if err := writer.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	due := time.Date(2026, time.March, 29, 2, 5, 0, 123000000, london)
	if ms, err := c.HGet(ctx, bucket+"payload", item.IdempotencyKey()).Int64(); err != nil || ms != due.UnixMilli() {
		t.Fatal("跨时区登记的原始毫秒值错误", ms, err)
	}
	claim := func(at time.Time, attempt int) task.DelayTaskLease {
		t.Helper()
		if got, err := worker.ClaimDue(ctx, at.Add(-time.Millisecond), 1); err != nil || len(got) != 0 {
			t.Fatal("在排期或租约到期前提前领取", at, got, err)
		}
		got, err := worker.ClaimDue(ctx, at, 1)
		if err != nil || len(got) != 1 || got[0].Attempts != attempt || got[0].Task.DueAt != due.UTC() {
			t.Fatal("到期后应恢复同一原始 UTC 毫秒时间", at, got, err)
		}
		return got[0]
	}
	claim(due, 1)
	expiry := due.UTC().Add(opts.LeaseTimeout)
	lease := claim(expiry, 2)
	retry := expiry.In(berlin).Add(time.Minute)
	if err := worker.Retry(ctx, lease, retry, context.DeadlineExceeded); err != nil {
		t.Fatal(err)
	}
	if err := worker.Complete(ctx, claim(retry.In(london), 3)); err != nil {
		t.Fatal(err)
	}
}

func TestIndexedSaveMissingOnly(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	now := time.Now().Truncate(time.Millisecond)
	prefix := fmt.Sprintf("tx:st3:%d", now.UnixNano())
	stats := new(task.SaveStats)
	backend := taskredis.NewBackend(txgoredis.NewClient(c), taskredis.Options{Stats: stats, Prefix: prefix, BucketCount: 1, LeaseTimeout: time.Second})
	item := task.DelayTask{Type: "data.Role", ID: int64(1001), Action: "save", DueAt: now}
	bucket, id := testSaveBucket(t, c, prefix, 0, 1), item.IdempotencyKey()
	repair := func() {
		t.Helper()
		if err := backend.EnqueueMissing(ctx, item); err != nil {
			t.Fatal(err)
		}
	}
	dropAndRepair := func() {
		t.Helper()
		if n, err := c.HDel(ctx, bucket+"payload", id).Result(); err != nil || n != 1 {
			t.Fatal("未能移除载荷", n, err)
		}
		repair()
		if raw, err := c.HGet(ctx, bucket+"payload", id).Int64(); err != nil || raw != item.DueAt.UnixMilli() {
			t.Fatal("未按 Dirty 时间补齐载荷", raw, err)
		}
	}
	claim := func(at time.Time, want int) task.DelayTaskLease {
		t.Helper()
		got, err := backend.ClaimDue(ctx, at, 1)
		if err != nil || len(got) != want {
			t.Fatalf("领取 %s 期望 %d，实际 %v %v", at, want, got, err)
		}
		if want == 0 {
			return task.DelayTaskLease{}
		}
		return got[0]
	}
	repair()
	lease := claim(now, 1)
	repair()
	if err := backend.Retry(ctx, lease, now.Add(time.Minute), errors.New("模拟版本冲突")); err != nil {
		t.Fatal(err)
	}
	dropAndRepair()
	repair()
	claim(now.Add(time.Minute-time.Millisecond), 0)
	lease = claim(now.Add(time.Minute), 1)
	if lease.Attempts != 2 || !lease.Task.DueAt.Equal(item.DueAt) {
		t.Fatal("补漏改变了退避次数或原始时间", lease)
	}
	// 过期租约由原来的领取流程修复。补漏不能提前接管。
	dropAndRepair()
	repair()
	if n, err := c.ZCard(ctx, bucket+"pending").Result(); err != nil || n != 0 {
		t.Fatal("补漏制造了后续任务", n, err)
	}
	expiry := now.Add(time.Minute + time.Second)
	claim(expiry.Add(-time.Millisecond), 0)
	old := lease
	lease = claim(expiry, 1)
	if err := backend.Complete(ctx, old); err != nil || lease.Attempts != 3 || lease.Token == old.Token {
		t.Fatal("旧租约完成应幂等，新租约应延续尝试次数", lease, err)
	}
	if err := backend.Retry(ctx, old, expiry, nil); !errors.Is(err, task.ErrLeaseLost) {
		t.Fatal("旧租约重试应报告失效", err)
	}
	if token, err := c.HGet(ctx, bucket+"token", id).Result(); err != nil || token != lease.Token {
		t.Fatal("旧租约影响新持有者", token, err)
	}
	next := item
	next.DueAt = now.Add(3*time.Minute + 123456*time.Nanosecond)
	if err := backend.Enqueue(ctx, next); err != nil {
		t.Fatal(err)
	}
	repair()
	if err := backend.Complete(ctx, lease); err != nil {
		t.Fatal(err)
	}
	claim(now.Add(2*time.Minute), 0)
	lease = claim(next.DueAt, 1)
	if !lease.Task.DueAt.Equal(next.DueAt.Truncate(time.Millisecond)) {
		t.Fatal("补漏覆盖后续任务")
	}
	next.DueAt = now.Add(4 * time.Minute)
	if err := backend.Enqueue(ctx, next); err != nil {
		t.Fatal(err)
	}
	dropAndRepair()
	if err := backend.Complete(ctx, lease); err != nil {
		t.Fatal("原租约无法完成", err)
	}
	claim(next.DueAt.Add(-time.Millisecond), 0)
	lease = claim(next.DueAt, 1)
	if lease.Attempts != 1 || lease.Task.IdempotencyKey() != id {
		t.Fatal("后续任务排期或身份错误", lease)
	}
	repair()
	if err := backend.Complete(ctx, lease); err != nil {
		t.Fatal(err)
	}
	claim(next.DueAt, 0)
	if stats.RepairScheduled.Load() != 1 || stats.RepairRestored.Load() != 3 || stats.RepairUnchanged.Load() != 5 ||
		stats.Completed.Load() != 3 || stats.Retried.Load() != 1 || stats.LeaseLost.Load() != 2 {
		t.Fatalf("补漏或结算统计错误 %+v", stats)
	}
}

func TestIndexedSaveOrphanPending(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:st7:pending:%d", time.Now().UnixNano())
	stats := new(task.SaveStats)
	backend := taskredis.NewBackend(txgoredis.NewClient(c), taskredis.Options{Stats: stats, Prefix: prefix, BucketCount: 1})
	item := task.DelayTask{Type: "data.Role", ID: int64(1001), Action: "save", DueAt: time.Now()}
	bucket, id := testSaveBucket(t, c, prefix, 0, 1), item.IdempotencyKey()
	if err := c.ZAdd(ctx, bucket+"pending", redis.Z{Score: 123, Member: id}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := backend.EnqueueMissing(ctx, item); err == nil || !strings.Contains(err.Error(), id) || !strings.Contains(err.Error(), "pending") {
		t.Fatalf("未报告孤立的 pending 及其任务身份 %v", err)
	}
	if stats.RepairErrors.Load() != 1 {
		t.Fatal("孤立 pending 应记一次补漏失败")
	}
	if score, err := c.ZScore(ctx, bucket+"pending", id).Result(); err != nil || score != 123 {
		t.Fatal("孤立排期被修改", score, err)
	}
	if n, err := c.Exists(ctx, bucket+"due", bucket+"busy", bucket+"payload", bucket+"token", bucket+"attempts").Result(); err != nil || n != 0 {
		t.Fatal("孤立排期被误修复", n, err)
	}
}

func TestIndexedDispatcherDrain(t *testing.T) {
	queue := &blockingDelayQueue{started: make(chan struct{}), release: make(chan struct{})}
	d := fusion.NewIndexedDispatcher(queue)
	item := task.DelayTask{Type: "data.Role", ID: int64(42), Action: "save", DueAt: time.Now()}
	d.Publish(item)
	root := lifecycle.NewWaitGroupContext(t.Context())
	defer root.Cancel()
	if err := d.Start(root); err != nil {
		t.Fatal(err)
	}
	select {
	case <-queue.started:
	case <-time.After(2 * time.Second):
		t.Fatal("未开始发布")
	}
	d.Publish(item)
	short, cancel := context.WithCancel(t.Context())
	cancel()
	if err := d.Drain(short); !errors.Is(err, context.Canceled) {
		t.Fatalf("在途未退出 %v", err)
	}
	close(queue.release)
	if err := d.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := root.CancelAndWait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n, saves := queue.snapshot(); n != 2 || len(saves) != 2 || !saves[1].DueAt.Equal(item.DueAt) {
		t.Fatalf("在途重入被吞 %v %v", n, saves)
	}
}

func TestIndexedDispatcherRedisRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	c := commitRedis(t)
	prefix := fmt.Sprintf("tx:dispatch:%d", time.Now().UnixNano())
	bucket := testSaveBucket(t, c, prefix, 0, 1)
	backend := taskredis.NewBackend(txgoredis.NewClient(c), taskredis.Options{Prefix: prefix, BucketCount: 1})
	queue := fusion.NewTaskQueue(backend)
	now := time.Now().Truncate(time.Millisecond)
	item := task.DelayTask{Type: "data.Role", ID: int64(1001), Action: "save", DueAt: now}
	claim := func(at time.Time) task.DelayTaskLease {
		t.Helper()
		leases, err := backend.ClaimDue(ctx, at, 1)
		if err != nil || len(leases) != 1 {
			t.Fatalf("领取失败 %v %v", leases, err)
		}
		return leases[0]
	}
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	old := claim(now)
	// 首次没发到 Redis。重投时旧任务仍 busy，新业务登记必须写 pending。
	next := item
	next.DueAt = now.Add(10 * time.Minute)
	publish := func(item task.DelayTask, loseReply bool) *fusion.DelayTaskDispatcher {
		t.Helper()
		offline := !loseReply
		delivered := make(chan error, 1)
		d := startIndexedDispatcher(t, delayedSaveFunc(func(ctx context.Context, save fusion.DelayedSave) error {
			if offline {
				offline = false
				return io.EOF
			}
			err := queue.Enqueue(ctx, save)
			select {
			case delivered <- err:
			case <-ctx.Done():
				return ctx.Err()
			}
			if loseReply {
				return io.ErrUnexpectedEOF
			}
			return err
		}))
		d.Publish(item)
		select {
		case err := <-delivered:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return d
	}
	d := publish(next, false)
	if err := d.Drain(ctx); err != nil || d.Stats.PublishErrors.Load() != 1 {
		t.Fatal("短时重投未成功", err, d.Stats)
	}
	if err := backend.Complete(ctx, old); err != nil {
		t.Fatal(err)
	}
	lease := claim(next.DueAt)
	if !lease.Task.DueAt.Equal(next.DueAt) || lease.Attempts != 1 {
		t.Fatal("旧租约结算后未保留新登记", lease)
	}
	if err := backend.Complete(ctx, lease); err != nil {
		t.Fatal(err)
	}

	// 另一条任务首投已执行但丢失应答。到期后不得用旧提示覆盖消费者的退避。
	item.ID = int64(1002)
	lost := publish(item, true)
	retryAt := now.Add(time.Minute)
	if err := backend.Retry(ctx, claim(now), retryAt, io.EOF); err != nil {
		t.Fatal(err)
	}
	if err := lost.Drain(ctx); err != nil || lost.Stats.PublishExpired.Load() != 1 || lost.Stats.PublishErrors.Load() != 1 {
		t.Fatal("已到期的提示不应再重投", err, lost.Stats)
	}
	if score, err := c.ZScore(ctx, bucket+"due", item.IdempotencyKey()).Result(); err != nil || int64(score) != retryAt.UnixMilli() {
		t.Fatal("应答丢失后覆盖了失败退避", score, err)
	}
}

func indexedMongoRoot(t *testing.T, prefix string) (*storageIntegrationStore, *meta.Registry, *txmongo.Adapter) {
	t.Helper()
	role := fusionRoot(prefix, "Role", 1001)
	role.spec.Mongo.Collection = fmt.Sprintf("st3_%d", time.Now().UnixNano())
	db := storageIntegrationMongo(t, t.Context())
	t.Cleanup(func() {
		if err := db.Collection(role.spec.Mongo.Collection).Drop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	types := meta.NewRegistry()
	if err := types.RegisterType(role.spec); err != nil {
		t.Fatal(err)
	}
	return role, types, mustMongoAdapter(t, txmongodriver.NewDatabase(db))
}

// 停旧写者后先用旧处理器排空无索引数据。切换后漏发的任务必须在回退之前补齐。
func TestIndexedCutoverAndRollback(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:st6:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	idx := commitKeys(t, c, prefix, prefix+":Role:{1001}")
	client := txgoredis.NewClient(c)
	adapter := mustRedisAdapter(t, client)
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: prefix + ":save", BucketCount: 1})
	queue := fusion.NewTaskQueue(backend)
	legacy := fusion.Strategy{RedisApplier: adapter, RedisLoader: adapter, RedisLocker: adapter, RedisBackfiller: adapter, MongoLoader: mongo, DelaySubmitter: integrationImmediateDelaySubmitter{queue}}
	store := fusionStore(t, client, prefix)
	run := func(indexed bool, want int, name string) {
		t.Helper()
		opts := fusion.DelayTaskHandlerOptions{RedisLocker: adapter, RedisRevisionReader: adapter, RedisRevisionTTL: adapter, DelayedSaveQueue: queue}
		if indexed {
			opts.Indexed = fusion.IndexedStores{"main": store}
		}
		handler := fusion.NewDelayTaskHandlerWithOptions(types, adapter, mongo, opts)
		scheduler := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Handler: handler})
		if n, err := scheduler.RunOnce(ctx, time.Now().Add(time.Hour)); err != nil || n != want {
			t.Fatalf("处理任务 %d，预期 %d，错误 %v", n, want, err)
		}
		doc, found, err := mongo.LoadDocument(ctx, role.spec, role.key)
		if err != nil || !found || doc["name"] != name || doc["items"] == nil {
			t.Fatalf("Mongo 读回 %v %v", doc, err)
		}
	}
	checkDirty := func(want int64) {
		t.Helper()
		if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != want {
			t.Fatalf("Dirty=%d，应为 %d，错误 %v", n, want, err)
		}
	}
	if err := storage.Create(ctx, legacy, role); err != nil {
		t.Fatal(err)
	}
	checkDirty(0)
	run(false, 1, "storage-integration")
	run(false, 0, "storage-integration")
	doc, rev, err := store.Load(ctx, role.spec, role.key)
	if err != nil || rev == "" || doc["name"] != "storage-integration" || doc["items"] == nil {
		t.Fatal(doc, rev, err)
	}
	role.SetName("indexed")
	hints, err := store.Commit(ctx, storage.FusionUpdate{Domain: "role", Store: role, Revision: rev})
	if err != nil || len(hints) != 1 {
		t.Fatal(hints, err)
	}
	// 模拟数据确认后、发布前退出。Save 此时为空，不能据此回退。
	run(true, 0, "storage-integration")
	checkDirty(1)
	recoverRoleDirty(t, c, prefix, &fusion.Recovery{Source: store, Save: backend}, time.Now().Add(time.Hour))
	run(true, 1, "indexed")
	checkDirty(0)
	run(true, 0, "indexed")
	doc, found, err := legacy.LoadDocument(ctx, role.spec, role.key)
	if err != nil || !found || doc["name"] != "indexed" || doc["items"] == nil {
		t.Fatal(doc, err)
	}
	role.ClearChanges()
	role.SetName("rollback")
	if err := storage.Save(ctx, legacy, role); err != nil {
		t.Fatal(err)
	}
	run(false, 1, "rollback")
	checkDirty(0)
}

// 单轮手动回写只统计存储接口调用，驱动的脚本加载和重定向不在此计数。
type saveIOProbe struct {
	beforeEval           func()
	lostReply            error
	save                 taskredis.ScriptClient
	mongo                storage.VersionedDocumentReplacer
	evals, reads, writes int
}

func (p *saveIOProbe) Eval(ctx context.Context, script string, keys []string, args ...any) (string, error) {
	p.evals++
	if p.beforeEval != nil {
		p.beforeEval()
	}
	result, err := p.save.Eval(ctx, script, keys, args...)
	if err == nil && p.lostReply != nil {
		return "", p.lostReply
	}
	return result, err
}

func (p *saveIOProbe) ReadDocumentVersion(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) (storage.DocumentVersion, error) {
	p.reads++
	return p.mongo.ReadDocumentVersion(ctx, spec, key)
}

func (p *saveIOProbe) ReplaceDocumentAtVersion(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, doc map[string]any, v storage.DocumentVersion) error {
	p.writes++
	return p.mongo.ReplaceDocumentAtVersion(ctx, spec, key, doc, v)
}

func TestIndexedExitRecovery(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("tx:st2:exit:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	exitAfterFusionCreate(t, prefix)
	// 缩短崩溃进程遗留的租约，不依赖进程执行解锁。
	if ok, err := c.PExpire(ctx, key+"@lock", time.Millisecond).Result(); err != nil || !ok {
		t.Fatalf("退出后租约 %t %v", ok, err)
	}
	client := txgoredis.NewClient(c)
	stats := new(task.SaveStats)
	unregister := metrics.RegisterFusionStats(stats)
	defer unregister()
	io := &saveIOProbe{save: client, mongo: mongo}
	data := &fusionScriptProbe{client: &client}
	store := fusionStore(t, data, prefix)
	adapter := mustRedisAdapter(t, client)
	backend := taskredis.NewBackend(io, taskredis.Options{Stats: stats, Prefix: prefix + ":save", BucketCount: 1})
	handler := fusion.NewDelayTaskHandlerWithOptions(types, adapter, io, fusion.DelayTaskHandlerOptions{
		Stats:   stats,
		Indexed: fusion.IndexedStores{"main": store}, RedisLocker: adapter, DelayedSaveQueue: fusion.NewTaskQueue(backend)})
	scheduler := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Stats: stats, Handler: handler})
	now := time.Now().Add(time.Hour)
	if n, err := scheduler.RunOnce(ctx, now); err != nil || n != 0 {
		t.Fatalf("不应已有任务 %d %v", n, err)
	}
	if stats.LastPollSuccess.Load() == 0 || stats.Claimed.Load() != 0 {
		t.Fatal("成功空轮询也应刷新时间")
	}
	recoverRoleDirty(t, c, prefix, &fusion.Recovery{Stats: stats, Source: store, Save: backend}, now)
	if n, err := scheduler.RunOnce(ctx, now); err != nil || n != 1 {
		t.Fatalf("修复后执行 %d %v", n, err)
	}
	w := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `tx_fusion_dirty_repair_total{result="scheduled"} 1`) {
		t.Fatal("未暴露本次补排期")
	}
	// 数据侧一次游标、32 页、读取和确认。Save 两次领取、一次补漏、一次完成。
	if data.calls != 35 || io.evals != 4 || io.reads != 1 || io.writes != 1 {
		t.Fatalf("补漏、回写与抓取的调用数异常，数据 %d，Save %d，Mongo 读 %d 写 %d", data.calls, io.evals, io.reads, io.writes)
	}
	doc, ok, err := mongo.LoadDocument(ctx, role.spec, role.key)
	if err != nil || !ok || doc["name"] != "ready" {
		t.Fatalf("退出后 Mongo 读回 %v %v", doc, err)
	}
	if count, err := c.ZCard(ctx, idx).Result(); err != nil || count != 0 {
		t.Fatalf("未清脏 %d %v", count, err)
	}
	if ttl, err := c.PTTL(ctx, key+"@v").Result(); err != nil || ttl > time.Hour || ttl < 59*time.Minute {
		t.Fatalf("清洁期限 %v %v", ttl, err)
	}
}

// 角色 1001 位于槽 15391，推进测试专属游标至对应区段。
func recoverRoleDirty(t *testing.T, c redis.UniversalClient, prefix string, repair *fusion.Recovery, now time.Time) {
	t.Helper()
	ctx := t.Context()
	cursor := prefix + ":dirty:v1:cursor"
	t.Cleanup(func() {
		if err := c.Del(context.Background(), cursor).Err(); err != nil {
			t.Error(err)
		}
	})
	if err := c.Set(ctx, cursor, 15391/64, 0).Err(); err != nil {
		t.Fatal(err)
	}
	for j := 0; j <= 15391%64; j++ {
		if err := repair.RunOnce(ctx, now); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIndexedSameScorePages(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("tx:st3:%d", time.Now().UnixNano())
	idx := commitKeys(t, c, prefix)
	now := time.Now()
	store := fusionStore(t, txgoredis.NewClient(c), prefix)
	member := func(id int) string {
		b, err := (task.DelayTask{Type: "data.Role", ID: id}).MarshalRecord()
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	entries := []redis.Z{{Score: float64(now.UnixMilli()), Member: "!"}}
	for i := 1; i <= 5; i++ {
		entries = append(entries, redis.Z{Score: float64(now.UnixMilli()), Member: member(i)})
	}
	entries = append(entries, redis.Z{Score: float64(now.Add(time.Minute).UnixMilli()), Member: member(6)})
	if err := c.ZAdd(ctx, idx, entries...).Err(); err != nil {
		t.Fatal(err)
	}
	items, next, err := store.DirtyPage(ctx, 15391, "", now, 2)
	if err == nil || next == "" || len(items) != 1 || items[0].ID != 1 {
		t.Fatalf("损坏条目阻塞同页 %v %q %v", items, next, err)
	}
	if err := c.ZRem(ctx, idx, member(1)).Err(); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= 4; i += 2 {
		items, next, err = store.DirtyPage(ctx, 15391, next, now, 2)
		if err != nil || len(items) != 2 || items[0].ID != i || items[1].ID != i+1 {
			t.Fatalf("跳页 %v %q %v", items, next, err)
		}
	}
	if next != "" {
		t.Fatalf("超过本轮时间边界 %q", next)
	}
}

func TestIndexedSavePayloadRecovery(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:st7:repair:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	// 1002 和 1001 的数据分槽，Save 任务放在同一桶。
	peer := fusionRoot(prefix, "Role", 1002)
	peer.spec = role.spec
	peerKey, peerIdx := prefix+":Role:{1002}", prefix+":dirty:v1:{s21365}"
	t.Cleanup(func() {
		if err := c.Del(context.Background(), peerIdx, peerKey, peerKey+":items", peerKey+"@v", peerKey+"@lock").Err(); err != nil {
			t.Error(err)
		}
	})
	client := txgoredis.NewClient(c)
	hot := mustRedisAdapter(t, client)
	store := fusionStore(t, client, prefix)
	s := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, RedisLoader: hot, RedisLocker: hot, MongoLoader: mongo}
	for _, root := range []*storageIntegrationStore{role, peer} {
		if err := applyStorageIntegrationStore(ctx, mongo, root.spec, root.key, root, storage.ApplyOptions{Upsert: true}); err != nil {
			t.Fatal(err)
		}
		if _, found, err := s.LoadDocument(ctx, root.spec, root.key); err != nil || !found {
			t.Fatal("回填原始背包", err)
		}
	}
	commit := func(root *storageIntegrationStore, name string, count int) []task.DelayTask {
		t.Helper()
		_, rev, err := store.Load(ctx, root.spec, root.key)
		if err != nil {
			t.Fatal(err)
		}
		root.ClearChanges()
		root.SetName(name)
		hints, err := store.Commit(ctx, storage.FusionUpdate{Store: root, Domain: "role", Revision: rev})
		if err != nil || len(hints) != count {
			t.Fatal("提交及首次发布提示", hints, err)
		}
		return hints
	}
	bucket := testSaveBucket(t, c, prefix+":save", 0, 1)
	stats := new(task.SaveStats)
	backend := taskredis.NewBackend(client, taskredis.Options{Stats: stats, Prefix: prefix + ":save", BucketCount: 1})
	handler := fusion.NewDelayTaskHandlerWithOptions(types, hot, mongo, fusion.DelayTaskHandlerOptions{
		Stats:   stats,
		Indexed: s.Indexed, RedisLocker: hot, DelayedSaveQueue: fusion.NewTaskQueue(backend)})
	scheduler := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Stats: stats, Handler: handler, RetryInitialDelay: time.Minute})
	item := commit(role, "first", 1)[0]
	id, now := item.IdempotencyKey(), item.DueAt.Add(time.Hour)
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	if err := backend.Enqueue(ctx, commit(peer, "healthy", 1)[0]); err != nil {
		t.Fatal(err)
	}
	if n, err := c.HDel(ctx, bucket+"payload", id).Result(); err != nil || n != 1 {
		t.Fatal("移除载荷", n, err)
	}
	if n, err := scheduler.RunOnce(ctx, now); n != 1 || err == nil || !strings.Contains(err.Error(), "missing payload") || !strings.Contains(err.Error(), id) {
		t.Fatal("应报告缺失任务并结算同页健康任务", n, err)
	}
	if stats.MissingPayload.Load() != 1 || stats.PollErrors.Load() != 1 || stats.LastPollSuccess.Load() != 0 ||
		stats.Claimed.Load() != 1 || stats.Completed.Load() != 1 || stats.Confirmed.Load() != 1 {
		t.Fatalf("部分领取不能刷新成功时间或漏记健康任务 %+v", stats)
	}
	if doc, found, err := mongo.LoadDocument(ctx, peer.spec, peer.key); err != nil || !found || doc["name"] != "healthy" {
		t.Fatal("补漏前健康记录未写回", doc, err)
	}
	if n, err := c.ZCard(ctx, peerIdx).Result(); err != nil || n != 0 {
		t.Fatal("健康记录未清脏", n, err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
		t.Fatal("缺载荷记录误清脏", n, err)
	}
	// 首次排期再早也不能丢弃仍有正文的记录。缺子键继续退避，修复后写回最新快照。
	ageDirtyMember(t, c, idx, item)
	recoverRoleDirty(t, c, prefix, &fusion.Recovery{Stats: stats, Source: store, Save: backend}, now)

	// 补回的任务只定位根记录。后续写入不再发提示，回写仍须读最新完整快照。
	commit(role, "latest", 0)
	body, err := c.GetDel(ctx, key+":items").Result()
	if err != nil {
		t.Fatal(err)
	}
	run := func(at time.Time, name string, dirty int64) {
		t.Helper()
		if n, err := scheduler.RunOnce(ctx, at); err != nil || n != 1 {
			t.Fatal("领取补回的任务", n, err)
		}
		doc, found, err := mongo.LoadDocument(ctx, role.spec, role.key)
		items, _ := doc["items"].(map[string]any)
		if err != nil || !found || doc["name"] != name || items["1001"] == nil {
			t.Fatalf("Mongo 应保留完整背包及名称 %s，实际 %v %v", name, doc, err)
		}
		if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != dirty {
			t.Fatal("Dirty 数量错误", n, err)
		}
	}
	run(now, "storage-integration", 1)
	retry := now.Add(time.Minute)
	if score, err := c.ZScore(ctx, bucket+"due", id).Result(); err != nil || int64(score) != retry.UnixMilli() {
		t.Fatal("缺子键未按原策略退避", score, err)
	}
	if err := c.Set(ctx, key+":items", body, 720*time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	run(retry, "latest", 0)
	if stats.RepairRestored.Load() != 1 || stats.Retried.Load() != 1 || stats.Confirmed.Load() != 2 ||
		stats.Completed.Load() != 2 || stats.LastPollSuccess.Load() == 0 || stats.Inflight.Load() != 0 {
		t.Fatalf("恢复后应各自核对租约与回写结果 %+v", stats)
	}
	if n, err := c.Exists(ctx, bucket+"due", bucket+"busy", bucket+"payload", bucket+"pending", bucket+"token", bucket+"attempts").Result(); err != nil || n != 0 {
		t.Fatal("确认后仍残留 Save 状态", n, err)
	}
}

func TestIndexedSubkeyIntegrity(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:st7:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	hot := mustRedisAdapter(t, client)
	store := fusionStore(t, client, prefix)
	s := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, RedisLoader: hot, RedisLocker: hot, MongoLoader: mongo}
	if err := applyStorageIntegrationStore(ctx, mongo, role.spec, role.key, role, storage.ApplyOptions{Upsert: true}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.LoadDocument(ctx, role.spec, role.key, "Name"); err != nil || !found {
		t.Fatal("投影触发完整回填", err)
	}
	commit := func() task.DelayTask {
		t.Helper()
		_, rev, err := store.Load(ctx, role.spec, role.key)
		if err != nil {
			t.Fatal(err)
		}
		hints, err := store.Commit(ctx, storage.FusionUpdate{Store: role, Domain: "role", Revision: rev})
		if err != nil || len(hints) != 1 {
			t.Fatal("提交", err, hints)
		}
		return hints[0]
	}
	save := func(target storage.VersionedDocumentReplacer, item task.DelayTask) error {
		h := fusion.NewDelayTaskHandlerWithOptions(types, hot, target, fusion.DelayTaskHandlerOptions{Indexed: s.Indexed, RedisLocker: hot})
		return h.HandleDelayTask(ctx, item)
	}
	role.ClearChanges()
	role.SetName("changed")
	item := commit()
	body, err := c.GetDel(ctx, key+":items").Result()
	if err != nil {
		t.Fatal("投影回填遗漏背包", err)
	}
	if _, _, err = store.Load(ctx, role.spec, role.key); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Errorf("带修订读取未拒绝缺键 %v", err)
	}
	for _, fields := range [][]string{nil, {"Items"}} {
		if _, ok, err := s.LoadDocument(ctx, role.spec, role.key, fields...); ok || !errors.Is(err, txredis.ErrOrphanedRecord) {
			t.Errorf("单读未拒绝缺键 %v %v", fields, err)
		}
		if docs, _, err := s.LoadDocuments(ctx, role.spec, []storage.RecordKey{role.key}, fields...); docs != nil || !errors.Is(err, txredis.ErrOrphanedRecord) {
			t.Errorf("批读交付残缺记录 %v %v", fields, err)
		}
	}
	if doc, ok, err := s.LoadDocument(ctx, role.spec, role.key, "Name"); err != nil || !ok || doc["name"] != "changed" {
		t.Fatal("只读主字段不应加载背包", doc, err)
	}
	if _, ok, err := hot.LoadDocument(ctx, role.spec, role.key); err != nil || !ok {
		t.Fatal("非索引读取仍允许稀疏子键", err)
	}
	checkUnconfirmed := func(err error, name string) {
		t.Helper()
		if !errors.Is(err, txredis.ErrOrphanedRecord) {
			t.Errorf("缺键未阻止确认 %v", err)
		}
		doc, ok, err := mongo.LoadDocument(ctx, role.spec, role.key)
		items, _ := doc["items"].(map[string]any)
		if err != nil || !ok || doc["name"] != name || items["1001"] == nil {
			t.Fatalf("Mongo 被残缺快照覆盖 %v %v", doc, err)
		}
		if ttl, err := c.TTL(ctx, key).Result(); err != nil || ttl < 719*time.Hour {
			t.Fatal("确认失败不应缩短主键期限", ttl, err)
		}
		if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
			t.Fatal("误清脏", n, err)
		}
	}
	checkUnconfirmed(save(mongo, item), "storage-integration")
	// 恢复原始子键，改在 Mongo 已写入、Redis 未确认之间丢键。
	if err = c.Set(ctx, key+":items", body, time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	during := integrationRedisMutatingDocumentReplacer{delegate: mongo, after: func(ctx context.Context) error {
		return c.Del(ctx, key+":items").Err()
	}}
	checkUnconfirmed(save(during, item), "changed")
	if err = c.Set(ctx, key+":items", body, time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	if err = save(mongo, item); err != nil {
		t.Fatal(err)
	}
	// 显式清空则允许覆盖 Mongo，并收敛全部热键的 TTL。
	role.changes = recordedChanges{{Path: changePath(fieldNode(changeFieldItems)), Op: change.OpClear}}
	if err = save(mongo, commit()); err != nil {
		t.Fatal(err)
	}
	doc, ok, err := mongo.LoadDocument(ctx, role.spec, role.key)
	items, isMap := doc["items"].(map[string]any)
	if err != nil || !ok || !isMap || len(items) != 0 {
		t.Fatal("合法清空未落盘", doc, err)
	}
	if ttl, err := c.TTL(ctx, key+":items").Result(); err != nil || ttl <= 0 || ttl > time.Hour {
		t.Fatal("清空后子键未保留清洁期限", ttl, err)
	}
}

func TestIndexedWriteDuringSave(t *testing.T) {
	for _, mode := range []string{"completed", "pending", "backoff", "current_pending", "lost_reply", "current"} {
		t.Run(mode, func(t *testing.T) { checkIndexedWriteDuringSave(t, mode) })
	}
}

func checkIndexedWriteDuringSave(t *testing.T, mode string) {
	c := commitRedis(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("tx:st3:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	store := fusionStore(t, client, prefix)
	adapter := mustRedisAdapter(t, client)
	stats := new(task.SaveStats)
	opts := taskredis.Options{Prefix: prefix, BucketCount: 1, LeaseTimeout: time.Second, Stats: stats}
	bucket := testSaveBucket(t, c, opts.Prefix, 0, 1)
	peer := taskredis.NewBackend(client, opts)
	probe := &saveIOProbe{save: client}
	backend := taskredis.NewBackend(probe, opts)

	handler := func(replacer storage.VersionedDocumentReplacer) *fusion.StorageTaskHandler {
		// 索引回写通过 LoadDirty 读取快照，不配置普通 Redis 读取器。
		return fusion.NewDelayTaskHandlerWithOptions(types, nil, replacer, fusion.DelayTaskHandlerOptions{
			Stats:   stats,
			Indexed: fusion.IndexedStores{"main": store}, RedisLocker: adapter, DelayedSaveQueue: fusion.NewTaskQueue(backend)})
	}
	lock := lockFusionRoot(t, c, role)
	item, err := store.Create(ctx, role.spec, role.key, map[string]any{"roleId": 1001, "name": "before"}, lock)
	if err != nil {
		t.Fatal(err)
	}
	if err = lock.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	update := func(name string) []task.DelayTask {
		_, rev, err := store.Load(ctx, role.spec, role.key)
		if err != nil {
			t.Fatal(err)
		}
		role.ClearChanges()
		role.SetName(name)
		hints, err := store.Commit(ctx, storage.FusionUpdate{Domain: "role", Store: role, Revision: rev})
		if err != nil {
			t.Fatal(err)
		}
		return hints
	}
	if err := peer.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	now := item.DueAt.Truncate(time.Millisecond)
	next := now.Add(time.Hour)
	var owner task.DelayTaskLease
	stale := mode == "completed" || mode == "pending" || mode == "backoff"
	during := integrationRedisMutatingDocumentReplacer{delegate: mongo, after: func(context.Context) error {
		if len(update("during")) != 0 {
			t.Fatal("重复登记")
		}
		// 在旧处理者解锁后、首次访问 Save 前推进领取时间。
		probe.beforeEval = func() {
			probe.beforeEval = nil
			if held, err := c.Exists(ctx, key+"@lock").Result(); err != nil || held != 0 {
				t.Fatalf("访问 Save 时仍持有数据锁 %d %v", held, err)
			}
			if stale {
				leases, err := peer.ClaimDue(ctx, now.Add(opts.LeaseTimeout), 1)
				if err != nil || len(leases) != 1 || leases[0].Attempts != 2 {
					t.Fatal("换代失败", leases, err)
				}
				owner = leases[0]
			}
			var err error
			switch mode {
			case "lost_reply":
				probe.lostReply = errors.New("结算应答丢失")
			case "completed":
				err = peer.Complete(ctx, owner)
			case "backoff":
				err = peer.Retry(ctx, owner, next, context.DeadlineExceeded)
			case "pending", "current_pending":
				follow := item
				follow.DueAt = next
				err = peer.Enqueue(ctx, follow)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		return nil
	}}
	worker := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Stats: stats, Handler: handler(during)})
	n, err := worker.RunOnce(ctx, now)
	if n != 1 {
		t.Fatal(n, err)
	}
	if mode == "lost_reply" {
		if !errors.Is(err, fusion.ErrSaveRequeue) || !errors.Is(err, probe.lostReply) || stats.SettleErrors.Load() != 1 || stats.FollowupErrors.Load() != 1 {
			t.Fatal("结算错误丢失", err, stats)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
		t.Fatal("修订变化误清脏", n, err)
	}
	if probe.evals != 2 {
		t.Errorf("应只领取和结算各一次，实际 %d 次请求", probe.evals)
	}
	if stats.HandlerErrors.Load() != 0 || stats.RevisionChanged.Load() != 1 || (stats.LeaseLost.Load() == 1) != stale {
		t.Fatalf("修订变化或失租计数错误 %+v", stats)
	}
	if mode == "completed" {
		if n, err := c.Exists(ctx, testSaveKeys(bucket)...).Result(); err != nil || n != 0 {
			t.Fatal("旧处理者重建已完成任务", n, err)
		}
		return
	}
	if mode == "pending" {
		if err := peer.Complete(ctx, owner); err != nil {
			t.Fatal(err)
		}
	}
	wantPayload, attempts := next, 1
	switch mode {
	case "current", "lost_reply":
		next = now.Add(role.spec.Storage.DelaySave.Duration)
		wantPayload = next
	case "backoff":
		wantPayload, attempts = now, 3
	}
	if early, err := peer.ClaimDue(ctx, next.Add(-time.Millisecond), 1); err != nil || len(early) != 0 {
		t.Fatal("后续排期被提前", early, err)
	}
	got, err := peer.ClaimDue(ctx, next, 1)
	if err != nil || len(got) != 1 || !got[0].Task.DueAt.Equal(wantPayload) || got[0].Attempts != attempts {
		t.Fatal("后续排期、载荷或尝试次数错误", got, err)
	}
	if mode != "current" {
		return
	}
	if err = handler(mongo).HandleDelayTask(ctx, got[0].Task); err != nil {
		t.Fatal(err)
	}
	if err := peer.Complete(ctx, got[0]); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Exists(ctx, testSaveKeys(bucket)...).Result(); err != nil || n != 0 {
		t.Fatal("重复续排", n, err)
	}
	if doc, ok, err := mongo.LoadDocument(ctx, role.spec, role.key); err != nil || !ok || doc["name"] != "during" {
		t.Fatalf("更新丢失 %v %v", doc, err)
	}
	version, err := mongo.ReadDocumentVersion(ctx, role.spec, role.key)
	if err != nil {
		t.Fatal(err)
	}
	if err = handler(mongo).HandleDelayTask(ctx, item); err != nil {
		t.Fatal(err)
	}
	if v, err := mongo.ReadDocumentVersion(ctx, role.spec, role.key); err != nil || v != version {
		t.Fatal("迟到任务重复写入 Mongo")
	}
	if len(update("after")) != 1 {
		t.Fatal("清脏后首次写入未登记")
	}
	lost := integrationRedisMutatingDocumentReplacer{delegate: mongo, after: func(context.Context) error {
		return c.Set(ctx, key+"@lock", "new-owner", time.Minute).Err()
	}}
	if err = handler(lost).HandleDelayTask(ctx, item); !errors.Is(err, txredis.ErrRecordLockLost) {
		t.Fatalf("失锁确认 %v", err)
	}
	if stats.Confirmed.Load() != 1 || stats.RevisionChanged.Load() != 1 {
		t.Fatalf("迟到空任务和失锁错误都不能记为确认 %+v", stats)
	}
	if token, err := c.Get(ctx, key+"@lock").Result(); err != nil || token != "new-owner" {
		t.Fatal("误删新令牌")
	}
	if err = c.Del(ctx, key, key+"@v", key+"@lock", key+":items").Err(); err != nil {
		t.Fatal(err)
	}
	if err = handler(mongo).HandleDelayTask(ctx, item); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Fatalf("热数据丢失未报告 %v", err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
		t.Fatal("误清脏")
	}
	strategy := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, RedisLoader: adapter, MongoLoader: mongo, RedisLocker: adapter}
	for _, opt := range []fusion.LoadOptions{{}, {SkipRedisBackfill: true}} {
		if _, _, err := strategy.LoadDocumentWithOptions(ctx, role.spec, role.key, opt); !errors.Is(err, txredis.ErrOrphanedRecord) {
			t.Fatalf("单条读取用旧 Mongo 掩盖脏正文丢失 %v", err)
		}
		if _, _, err := strategy.LoadDocumentsWithOptions(ctx, role.spec, []storage.RecordKey{role.key}, opt); !errors.Is(err, txredis.ErrOrphanedRecord) {
			t.Fatalf("批量读取用旧 Mongo 掩盖脏正文丢失 %v", err)
		}
	}
}

// 仅推进索引中的首次排期，不靠等待或修改 Save 重试时间判定过期。
func ageDirtyMember(t *testing.T, c redis.UniversalClient, idx string, item task.DelayTask) time.Time {
	t.Helper()
	member, err := item.MarshalRecord()
	if err != nil {
		t.Fatal(err)
	}
	due := time.Now().Add(-fusion.DefaultDirtyTTL - time.Hour).Truncate(time.Millisecond)
	if n, err := c.ZAdd(t.Context(), idx, redis.Z{Score: float64(due.UnixMilli()), Member: member}).Result(); err != nil || n != 0 {
		t.Fatal("应只调整已有成员", n, err)
	}
	return due
}

func TestIndexedExpiredDirty(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:expired:%d", time.Now().UnixNano())
	role, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	hot := mustRedisAdapter(t, client)
	store := fusionStore(t, client, prefix)
	strategy := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, RedisLoader: hot, RedisLocker: hot, MongoLoader: mongo}
	if err := applyStorageIntegrationStore(ctx, mongo, role.spec, role.key, role, storage.ApplyOptions{Upsert: true}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := strategy.LoadDocument(ctx, role.spec, role.key); err != nil || !found {
		t.Fatal("回填 Mongo 基线", err)
	}
	_, rev, err := store.Load(ctx, role.spec, role.key)
	if err != nil {
		t.Fatal(err)
	}
	role.ClearChanges()
	role.SetName("unconfirmed")
	hints, err := store.Commit(ctx, storage.FusionUpdate{Store: role, Domain: "role", Revision: rev})
	if err != nil || len(hints) != 1 {
		t.Fatal("首次变脏", hints, err)
	}
	due := ageDirtyMember(t, c, idx, hints[0])
	now := time.Now().Truncate(time.Millisecond)
	other := hints[0]
	other.Type = "data.Bag"
	sibling, err := other.MarshalRecord()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ZAdd(ctx, idx, redis.Z{Score: float64(now.UnixMilli()), Member: sibling}).Err(); err != nil {
		t.Fatal(err)
	}
	bucket := testSaveBucket(t, c, prefix+":save", 0, 1)
	stats := new(task.SaveStats)
	backend := taskredis.NewBackend(client, taskredis.Options{Stats: stats, Prefix: prefix + ":save", BucketCount: 1})
	recoverRoleDirty(t, c, prefix, &fusion.Recovery{Stats: stats, Source: store, Save: backend}, now)
	handler := fusion.NewDelayTaskHandlerWithOptions(types, hot, mongo, fusion.DelayTaskHandlerOptions{
		Stats:   stats,
		Indexed: strategy.Indexed, RedisLocker: hot, DelayedSaveQueue: fusion.NewTaskQueue(backend)})
	scheduler := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Stats: stats, Handler: handler})
	if err := c.Del(ctx, key, key+":items").Err(); err != nil {
		t.Fatal(err)
	}
	if err := handler.HandleDelayTask(ctx, hints[0]); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Fatal("修订号仍在，不能回收", err)
	}
	// 第一次领取时热键仍部分存在，只退避，不报告损失。后续确认整组丢失仍须逐条取证。
	logs := captureFusionLogs(t)
	if n, err := scheduler.RunOnce(ctx, now); err != nil || n != 1 || stats.Retried.Load() != 1 || stats.Expired.Load() != 0 {
		t.Fatal("热键残缺应保留任务并退避", n, err)
	}
	if got := logs.Records(); len(got) != 1 || got[0].Message != "delay task handler failed" {
		t.Fatal("首次异常未按单条坏记录取证", got)
	}
	if err := c.Del(ctx, key+"@v").Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := strategy.LoadDocument(ctx, role.spec, role.key); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Fatal("冷读不能自行丢弃 Dirty", err)
	}
	// 模拟读取与清理之间发生的变化，旧观察结果不能清理新状态。
	lock := lockFusionRoot(t, c, role)
	if err := store.DiscardExpired(ctx, role.spec, role.key, lock, due.Add(-time.Hour)); !errors.Is(err, txredis.ErrRevisionConflict) {
		t.Fatal("排期变化仍允许清理", err)
	}
	if err := c.Set(ctx, key, "@tx:deleted", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := store.DiscardExpired(ctx, role.spec, role.key, lock, due); !errors.Is(err, txredis.ErrRevisionConflict) {
		t.Fatal("不能丢弃新出现的删除意图", err)
	}
	if err := c.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	if err := lock.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.DiscardExpired(ctx, role.spec, role.key, lock, due); !errors.Is(err, txredis.ErrRecordLockLost) {
		t.Fatal("失锁仍允许清理", err)
	}
	discoveryStart := time.Now().Unix()
	if n, err := scheduler.RunOnce(ctx, now.Add(time.Minute)); err != nil || n != 1 {
		t.Fatal("退避后应正常领取", n, err)
	}
	if last := stats.LastExpired.Load(); last < discoveryStart || last > time.Now().Unix() {
		t.Fatalf("应记录本次发现时间，实际为 %d，首次应回写时间为 %v", last, due)
	}
	if members, err := c.ZRange(ctx, idx, 0, -1).Result(); err != nil || len(members) != 1 || members[0] != string(sibling) {
		t.Fatal("共享 Dirty 索引只能移除本条过期记录", members, err)
	}
	if n, err := c.Exists(ctx, bucket+"due", bucket+"busy", bucket+"payload", bucket+"pending", bucket+"token", bucket+"attempts").Result(); err != nil || n != 0 {
		t.Fatal("过期任务仍有 Save 残留", n, err)
	}
	if stats.HandlerErrors.Load() != 1 || stats.Expired.Load() != 1 || stats.Confirmed.Load() != 0 || stats.Completed.Load() != 1 ||
		stats.CandidatesDay.Load() != 1 || stats.RepairScheduled.Load() != 1 {
		t.Fatalf("超期回收不属于 Mongo 确认 %+v", stats)
	}
	records := logs.Records()
	if len(records) != 2 || records[1].Level != slog.LevelError || records[1].Message != "fusion dirty record expired before save" ||
		!recordAttrContains(records[1], "taskType", "data.Role") || !recordAttrContains(records[1], "redisRoute", "main") ||
		!recordAttrContains(records[1], "taskID", "1001") || !recordAttrContains(records[1], "redisKey", key) ||
		!recordAttrContains(records[1], "firstDueAt", due.Format("2006-01-02")) || !recordAttrContains(records[1], "mongoExists", "true") {
		t.Fatal("异常日志不能定位记录", records)
	}
	doc, ok, err := strategy.LoadDocument(ctx, role.spec, role.key)
	if err != nil || !ok || doc["name"] != "storage-integration" {
		t.Fatal("回收后应能读取未被覆盖的 Mongo 基线", doc, err)
	}
}

func TestIndexedBoundedPublish(t *testing.T) {
	queue := &retryingDelayQueue{}
	d := fusion.NewIndexedDispatcher(queue)
	stats := new(task.SaveStats)
	d.Stats = stats
	now := time.Now()
	first := task.DelayTask{Type: "data.Role", ID: 1, DueAt: now}
	for i := 1; i <= 4097; i++ {
		item := first
		item.ID = i
		d.Publish(item)
	}
	later := first
	later.DueAt = now.Add(time.Hour)
	d.Publish(later)
	if stats.PublishPending.Load() != 4096 || stats.PublishDeferred.Load() != 1 {
		t.Fatalf("重复登记不应增加待发数 %+v", stats)
	}
	if err := d.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	n, saves := queue.snapshot()
	if n != 4096 {
		t.Fatalf("积压数量 %d", n)
	}
	for _, s := range saves {
		if !s.DueAt.Equal(now) || s.Key.ID == 4097 {
			t.Fatalf("覆盖首次时间或越界 %v", s)
		}
	}
	offline := &retryingDelayQueue{failures: 10}
	d = fusion.NewIndexedDispatcher(offline)
	d.Stats = stats
	d.Publish(first, task.DelayTask{Type: "data.Role", ID: 2, DueAt: now})
	if err := d.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	d.Publish(first)
	if err := d.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if stats.PublishDeferred.Load() != 2 || stats.PublishPending.Load() != 0 || stats.PublishErrors.Load() != 1 {
		t.Fatalf("排水不能重置累计拒收和发布失败 %+v", stats)
	}
	if n, _ := offline.snapshot(); n != 1 {
		t.Fatalf("断供时未停止发布 %d", n)
	}
}

func TestIndexedCreateConflictAndBackfill(t *testing.T) {
	c := commitRedis(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	prefix := fmt.Sprintf("tx:st3:%d", time.Now().UnixNano())
	role, _, mongo := indexedMongoRoot(t, prefix)
	// 与 GDRole 一样，空背包在 Mongo 和回填文档中均可省略。
	role.spec.DocumentFactory = func() any {
		return &struct {
			RoleID int64          `json:"roleId" bson:"roleId"`
			Name   string         `json:"name" bson:"name"`
			Items  map[string]any `json:"items,omitempty" bson:"items,omitempty"`
		}{}
	}
	role.spec.Storage.DelayDelete.Duration = 0
	types := meta.NewRegistry()
	if err := types.RegisterType(role.spec); err != nil {
		t.Fatal(err)
	}
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	adapter := mustRedisAdapter(t, client)
	store := fusionStore(t, client, prefix)
	queue := &integrationRecordingDelayQueue{}
	strategy := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, Hints: fusion.NewIndexedDispatcher(queue), RedisLoader: adapter, RedisLocker: adapter, MongoLoader: mongo}
	type result struct {
		ok  bool
		err error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			ok, err := strategy.BackfillDocumentWithOptions(ctx, role.spec, role.key, map[string]any{"roleId": int64(1001), "name": "new"}, storage.ApplyOptions{})
			results <- result{ok, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.ok == b.ok {
		t.Fatalf("并发创建 %v %v", a, b)
	}
	if err := strategy.Hints.Drain(ctx); err != nil || len(queue.ops) != 1 {
		t.Fatalf("登记 %v %v", queue, err)
	}
	checkEmpty := func() {
		t.Helper()
		if body, err := c.Get(ctx, key+":items").Result(); err != nil || body != "{}" {
			t.Fatalf("省略的子文档未占位 %q %v", body, err)
		}
	}
	checkEmpty()
	item := queue.ops[0].Task(time.Now())
	blocker := &integrationBlockingDocumentReplacer{delegate: mongo, entered: make(chan struct{}), release: make(chan struct{})}
	handler := fusion.NewDelayTaskHandlerWithOptions(types, adapter, blocker, fusion.DelayTaskHandlerOptions{Indexed: strategy.Indexed, RedisLocker: adapter, DelayedSaveQueue: queue})
	replace := func(name string) {
		t.Helper()
		version, err := mongo.ReadDocumentVersion(ctx, role.spec, role.key)
		if err != nil {
			t.Fatal(err)
		}
		if err := mongo.ReplaceDocumentAtVersion(ctx, role.spec, role.key, map[string]any{"roleId": int64(1001), "name": name}, version); err != nil {
			t.Fatal(err)
		}
	}
	replace("baseline")
	done := make(chan error, 1)
	go func() { done <- handler.HandleDelayTask(ctx, item) }()
	select {
	case <-blocker.entered:
	case err := <-done:
		t.Fatalf("未进入条件写 %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	replace("conflict")
	close(blocker.release)
	if err := <-done; !errors.Is(err, txmongo.ErrVersionConflict) {
		t.Fatalf("应版本冲突 %v", err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
		t.Fatalf("冲突误清脏 %d %v", n, err)
	}
	// 未配置清洁期限时也必须检查占位键，不能在 Mongo 已写入后直接清脏。
	during := integrationRedisMutatingDocumentReplacer{delegate: mongo, after: func(ctx context.Context) error {
		return c.Del(ctx, key+":items").Err()
	}}
	interrupted := fusion.NewDelayTaskHandlerWithOptions(types, adapter, during, fusion.DelayTaskHandlerOptions{Indexed: strategy.Indexed, RedisLocker: adapter})
	if err := interrupted.HandleDelayTask(ctx, item); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Fatalf("清洁期限为零时漏检缺键 %v", err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 1 {
		t.Fatalf("缺少占位键误清脏 %d %v", n, err)
	}
	if err := c.Set(ctx, key+":items", "{}", 720*time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	if err := handler.HandleDelayTask(ctx, item); err != nil {
		t.Fatal(err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 0 {
		t.Fatalf("未清脏 %d %v", n, err)
	}
	if ttl, err := c.TTL(ctx, key).Result(); err != nil || ttl < 719*time.Hour {
		t.Fatalf("未保留安全 TTL %v %v", ttl, err)
	}
	for _, batch := range []bool{false, true} {
		if err := c.Del(ctx, key, key+"@v", key+":items").Err(); err != nil {
			t.Fatal(err)
		}
		if batch {
			docs, ok, err := strategy.LoadDocuments(ctx, role.spec, []storage.RecordKey{role.key})
			if err != nil || !ok[0] || docs[0]["name"] != "new" {
				t.Fatalf("批量回填 %v %v", docs, err)
			}
		} else {
			doc, ok, err := strategy.LoadDocument(ctx, role.spec, role.key)
			if err != nil || !ok || doc["name"] != "new" {
				t.Fatalf("单条回填 %v %v", doc, err)
			}
		}
		if doc, rev, err := store.Load(ctx, role.spec, role.key); err != nil || rev == "" || doc["name"] != "new" {
			t.Fatalf("回填缺少正文或修订 %v %s %v", doc, rev, err)
		}
		checkEmpty()
		if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 0 {
			t.Fatalf("回填误登记 %d %v", n, err)
		}
	}
}

func TestIndexedRuntimeSaveRecovery(t *testing.T) {
	data, save := os.Getenv("TX_ST2_REDIS_URI"), os.Getenv("TX_ST3_SAVE_URI")
	if data == "" || save == "" || os.Getenv("TX_ST2_CLUSTER_ADDR") != "" {
		t.Skip("运行时专项需两个独立的单机 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	c := commitRedis(t)
	prefix := fmt.Sprintf("tx:st3:%d", time.Now().UnixNano())
	original, _, mongo := indexedMongoRoot(t, prefix)
	// 1878 的槽为 7424，正好位于游标区段起点。只推进测试数据的时间和游标。
	role := fusionRoot(prefix, "Role", 1878)
	role.spec.Mongo.Collection = original.spec.Mongo.Collection
	role.spec.Storage.DelaySave.Duration = 50 * time.Millisecond
	types := meta.NewRegistry()
	if err := types.RegisterType(role.spec); err != nil {
		t.Fatal(err)
	}
	cursor, idx, key := prefix+":dirty:v1:cursor", prefix+":dirty:v1:{s5438}", prefix+":Role:{1878}"
	t.Cleanup(func() {
		if err := c.Del(context.Background(), cursor, idx, key, key+"@v", key+"@lock", key+":items").Err(); err != nil {
			t.Error(err)
		}
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	down := "redis://" + listener.Addr().String() + "/0"
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	opts := storageruntime.Config{DelayTaskPrefix: prefix + ":save", DelayTaskBuckets: 1, SchedulerPoll: 20 * time.Millisecond}
	start := func(endpoint string) *storageruntime.Runtime {
		t.Helper()
		rt := storageruntime.New(ctx)
		t.Cleanup(func() {
			if err := rt.CloseMongo(context.Background()); err != nil {
				t.Error(err)
			}
			if err := rt.CloseRedis(); err != nil {
				t.Error(err)
			}
		})
		redisCfg := storageconfig.NewRedisConfig(map[string]string{"main": data, "fusion": endpoint})
		if err := rt.StartIndexedRedis(ctx, redisCfg, prefix, ""); err != nil {
			t.Fatal(err)
		}
		if err := rt.ProbeBackend(ctx, storage.BackendRedis); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.RedisClient("fusion"); err == nil {
			t.Fatal("专用 Save 不能被业务借用")
		}
		mongoCfg := storageconfig.NewRouteTableConfig(map[string]storageconfig.RouteTarget{"main": {Rules: []storageconfig.RouteRule{{Shards: []string{os.Getenv("TX_MONGO_URI") + "/tx_storage_integration"}}}}})
		if err := rt.StartMongo(ctx, mongoCfg); err != nil {
			t.Fatal(err)
		}
		if err := rt.StartFusion(ctx, opts, types); err != nil {
			t.Fatal(err)
		}
		return rt
	}
	writer := start(down)
	publisher := lifecycle.NewWaitGroupContext(ctx)
	t.Cleanup(func() { publisher.Cancel(); publisher.Wait() })
	if err := writer.StartDelayTaskDispatcher(publisher); err != nil {
		t.Fatal(err)
	}
	created, err := writer.ChangeWriter().(storage.DocumentBackfiller).BackfillDocumentWithOptions(ctx, role.spec, role.key, map[string]any{"roleId": int64(1878), "name": "first"}, storage.ApplyOptions{})
	if err != nil || !created {
		t.Fatalf("独立 Save 不可用时创建 %t %v", created, err)
	}
	// 首次到期仅 50 毫秒，首投失败后已经赶不上下一次重投。先等正常运行时释放提示。
	for writer.FusionStats().PublishExpired.Load() == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err = writer.DrainDelayTaskDispatcher(ctx); err != nil {
		t.Fatal(err)
	}
	if err = publisher.CancelAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if stats := writer.FusionStats(); stats.PublishPending.Load() != 0 || stats.PublishErrors.Load() != 1 || stats.PublishExpired.Load() != 1 {
		t.Fatal("独立 Save 断供时应记录失败和超窗，排水不再重发")
	}
	if err = writer.CloseRedis(); err != nil {
		t.Fatal(err)
	}
	if err = writer.CloseMongo(ctx); err != nil {
		t.Fatal(err)
	}
	members, err := c.ZRangeWithScores(ctx, idx, 0, -1).Result()
	if err != nil || len(members) != 1 {
		t.Fatalf("关闭丢失索引 %v %v", members, err)
	}
	// 补漏宽限期按 Redis 中的原定回写时间计算，不随本地提示退出而提前。
	if err = c.Set(ctx, cursor, 7424/64, 0).Err(); err != nil {
		t.Fatal(err)
	}
	saveOpts, err := redis.ParseURL(save)
	if err != nil {
		t.Fatal(err)
	}
	saveOpts.MaxRetries = -1
	saveClient := redis.NewClient(saveOpts)
	defer saveClient.Close()
	recovery := fusion.Recovery{
		Stats:  new(task.SaveStats),
		Source: fusionStore(t, txgoredis.NewClient(c), prefix),
		Save:   taskredis.NewBackend(txgoredis.NewClient(saveClient), taskredis.Options{Prefix: opts.DelayTaskPrefix, BucketCount: 1}),
	}
	before := time.UnixMilli(int64(members[0].Score)).Add(20*time.Minute - time.Millisecond)
	if err = recovery.RunOnce(ctx, before); err != nil || recovery.Stats.CandidatesRecent.Load() != 0 || recovery.Stats.SlotsCompleted.Load() != 1 {
		t.Fatal("宽限期内不应发现补漏候选", err, recovery.Stats)
	}
	if err = c.ZAdd(ctx, idx, redis.Z{Member: members[0].Member, Score: float64(time.Now().Add(-21 * time.Minute).UnixMilli())}).Err(); err != nil {
		t.Fatal(err)
	}
	if err = c.Set(ctx, cursor, 7424/64, 0).Err(); err != nil {
		t.Fatal(err)
	}

	worker := start(save)
	root := lifecycle.NewWaitGroupContext(ctx)
	defer func() {
		if err := root.CancelAndWait(context.Background()); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			return
		}
		stats := worker.FusionStats()
		if stats.RepairScheduled.Load() != 1 || stats.CandidatesRecent.Load() != 1 || stats.PagesOK.Load() == 0 ||
			stats.Completed.Load() != 2 || stats.Confirmed.Load() != 2 || stats.Claimed.Load() != 2 ||
			stats.PublishPending.Load() != 0 || stats.Inflight.Load() != 0 || stats.LastPollSuccess.Load() == 0 {
			t.Errorf("未接入同一组发布、补漏和消费统计 %+v", stats)
		}
	}()
	if err = worker.PrepareDelayScheduler(opts); err != nil {
		t.Fatal(err)
	}
	if err = worker.StartDelayScheduler(root); err != nil {
		t.Fatal(err)
	}
	waitSaved := func(name string) {
		t.Helper()
		for {
			n, err := c.ZCard(ctx, idx).Result()
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				// 清脏在结算租约前。等 Save 也完成，才能验证正常退出无遗留。
				remaining, err := saveClient.Exists(ctx, opts.DelayTaskPrefix+":0:{s7920}:payload").Result()
				if err != nil {
					t.Fatal(err)
				}
				if remaining == 0 {
					break
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
		if doc, ok, err := mongo.LoadDocument(ctx, role.spec, role.key); err != nil || !ok || doc["name"] != name {
			t.Fatalf("Mongo 读回 %s %v %v", name, doc, err)
		}
	}
	waitSaved("first")
	if err = worker.StartDelayTaskDispatcher(root); err != nil {
		t.Fatal(err)
	}
	if err = c.Del(ctx, key, key+"@v").Err(); err != nil {
		t.Fatal(err)
	}
	if err = c.Set(ctx, key+":items", `{"items":{}}`, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = worker.LoadFusion(ctx, role.spec, role.key); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Fatalf("残留子键不能作为完整快照 %v", err)
	}
	if err = c.Del(ctx, key+":items").Err(); err != nil {
		t.Fatal(err)
	}
	doc, rev, err := worker.LoadFusion(ctx, role.spec, role.key)
	if err != nil || doc["name"] != "first" || rev == "" {
		t.Fatalf("重新回填 %v %v %v", doc, rev, err)
	}
	role.ClearChanges()
	role.SetName("latest")
	if err = worker.CommitFusion(ctx, "main", storage.FusionUpdate{Domain: "role", Store: role, Revision: rev}); err != nil {
		t.Fatal(err)
	}
	waitSaved("latest")
	if err = worker.DrainDelayTaskDispatcher(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestFusionRecordLockContention(t *testing.T) {
	c := commitRedis(t)
	role := fusionRoot(fmt.Sprintf("tx:lock:%d", time.Now().UnixNano()), "Role", 1001)
	lock := lockFusionRoot(t, c, role)
	defer func() {
		if err := lock.Unlock(t.Context()); err != nil {
			t.Fatal(err)
		}
	}()
	adapter := mustRedisAdapter(t, txgoredis.NewClient(c))
	_, err := adapter.LockRecord(t.Context(), role.spec, role.key, storage.LockOptions{TTL: time.Second})
	if !errors.Is(err, txredis.ErrRecordLockTimeout) {
		t.Fatalf("被其他持有者占用应可识别为锁等待超时 %v", err)
	}
	if _, failed := storage.BackendFromError(err); failed {
		t.Fatal("锁竞争不能关闭共享后端准入")
	}
}
