package tests

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	txredis "github.com/ngnl47/tx/storage/redis"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/ngnl47/tx/storage/task"
	taskredis "github.com/ngnl47/tx/storage/task/redis"
)

func TestIndexedDeletionRecovery(t *testing.T) {
	ctx := t.Context()
	c := commitRedis(t)
	prefix := fmt.Sprintf("tx:st5:%d", time.Now().UnixNano())
	r, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	hot := mustRedisAdapter(t, client)
	store := fusionStore(t, client, prefix)
	cold := &failingDeleteMongo{DocumentLoader: mongo, VersionedDocumentReplacer: mongo, delete: mongo, fail: true}
	queue := &integrationRecordingDelayQueue{}
	s := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, Hints: fusion.NewIndexedDispatcher(queue), RedisLoader: hot, RedisLocker: hot, MongoLoader: cold}
	if err := applyStorageIntegrationStore(ctx, mongo, r.spec, r.key, r, storage.ApplyOptions{Upsert: true}); err != nil {
		t.Fatal(err)
	}
	doc, ok, err := s.LoadDocument(ctx, r.spec, r.key)
	if err != nil || !ok {
		t.Fatal("冷加载", err)
	}
	_, revision, err := store.Load(ctx, r.spec, r.key)
	if err != nil || revision == "" {
		t.Fatal("未取得回填修订", err)
	}
	if err = s.ApplyDelete(ctx, r.spec, r.key); err == nil {
		t.Fatal("吞掉 Mongo 删除失败")
	}
	if marker, err := c.Get(ctx, key).Result(); err != nil || marker != "@tx:deleted" {
		t.Fatalf("删除意图未登记 %q %v", marker, err)
	}
	if n, err := c.Exists(ctx, key+"@v", key+":items").Result(); err != nil || n != 0 {
		t.Fatal("残留修订或子键", n, err)
	}
	for _, k := range []string{key, idx} {
		if ttl, err := c.PTTL(ctx, k).Result(); err != nil || ttl != -1 {
			t.Fatalf("删除意图或索引过期 %s %v %v", k, ttl, err)
		}
	}
	if err = s.Hints.Drain(ctx); err != nil || len(queue.ops) != 1 {
		t.Fatal("未登记延迟恢复", err, queue.ops)
	}
	for _, fields := range [][]string{nil, {"Items"}} {
		if _, ok, err := s.LoadDocument(ctx, r.spec, r.key, fields...); err != nil || ok {
			t.Fatal("删除中读回旧数据", ok, err)
		}
		if _, found, err := s.LoadDocuments(ctx, r.spec, []storage.RecordKey{r.key}, fields...); err != nil || len(found) != 1 || found[0] {
			t.Fatal("删除中批量读回旧数据", found, err)
		}
		opt := fusion.LoadOptions{SkipRedisBackfill: true}
		if _, ok, err := s.LoadDocumentWithOptions(ctx, r.spec, r.key, opt, fields...); err != nil || ok {
			t.Fatal("跳过回填仍须隐藏删除中的记录", ok, err)
		}
		if _, found, err := s.LoadDocumentsWithOptions(ctx, r.spec, []storage.RecordKey{r.key}, opt, fields...); err != nil || len(found) != 1 || found[0] {
			t.Fatal("跳过回填时批量读回旧数据", found, err)
		}
	}
	lock := lockFusionRoot(t, c, r)
	if err := store.Backfill(ctx, r.spec, r.key, doc, lock); !errors.Is(err, storage.ErrDeletionPending) {
		t.Fatal("旧冷记录回填", err)
	}
	if _, err := store.Create(ctx, r.spec, r.key, doc, lock); !errors.Is(err, storage.ErrDeletionPending) {
		t.Fatal("删除中重建", err)
	}
	if err := lock.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	stale := storage.FusionUpdate{Store: r, Domain: "role", Revision: revision}
	if _, err := store.Commit(ctx, stale); !errors.Is(err, storage.ErrDeletionPending) {
		t.Fatal("旧更新未拒绝", err)
	}
	// 丢弃本地发布，只用真实 Dirty 分页和 Save 补漏。推进检查时间，不等待完整巡检周期。
	cold.fail = false
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: prefix + ":save", BucketCount: 1})
	handler := fusion.NewDelayTaskHandlerWithOptions(types, hot, cold, fusion.DelayTaskHandlerOptions{Indexed: s.Indexed, RedisLocker: hot})
	scheduler := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Handler: handler})
	now := time.Now().Add(time.Hour)
	recoverRoleDirty(t, c, prefix, &fusion.Recovery{Source: store, Save: backend}, now)
	if n, err := scheduler.RunOnce(ctx, now); err != nil || n != 1 {
		t.Fatal("补漏未驱动删除", n, err)
	}
	if _, ok, err := mongo.LoadDocument(ctx, r.spec, r.key); err != nil || ok {
		t.Fatal("未删除 Mongo", err)
	}
	if n, err := c.Exists(ctx, key, key+"@v", key+":items", idx).Result(); err != nil || n != 0 {
		t.Fatal("删除未收尾", n, err)
	}
	// 旧任务只读取当前意图，不能把删除动作带到重建后的记录。
	item := queue.ops[0].Task(now)
	if err := handler.HandleDelayTask(ctx, item); err != nil {
		t.Fatal(err)
	}
	s.Hints = fusion.NewIndexedDispatcher(queue)
	if ok, err := s.BackfillDocumentWithOptions(ctx, r.spec, r.key, map[string]any{"roleId": int64(1001), "name": "next"}, storage.ApplyOptions{}); err != nil || !ok {
		t.Fatal("顺序重建", err)
	}
	if _, err := store.Commit(ctx, stale); !errors.Is(err, txredis.ErrRevisionConflict) {
		t.Fatal("旧修订覆盖新根", err)
	}
	lock = lockFusionRoot(t, c, r)
	if err := store.ConfirmDeletion(ctx, r.spec, r.key, lock); !errors.Is(err, txredis.ErrRevisionConflict) {
		t.Fatal("持锁但无删除意图时误删新根", err)
	}
	if err := lock.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	if err := handler.HandleDelayTask(ctx, item); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := mongo.LoadDocument(ctx, r.spec, r.key); err != nil || !ok || got["name"] != "next" {
		t.Fatal("迟到任务误删新根", got, err)
	}
	// 仅主键可以表达整条删除意图。损坏的子键不能触发 Mongo 删除。
	_, rev, err := store.Load(ctx, r.spec, r.key)
	if err != nil {
		t.Fatal(err)
	}
	r.SetName("pending")
	if _, err := store.Commit(ctx, storage.FusionUpdate{Store: r, Domain: "role", Revision: rev}); err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, key+":items", "@tx:deleted", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hot.LoadDocuments(ctx, r.spec, []storage.RecordKey{r.key}); err == nil || errors.Is(err, storage.ErrDeletionPending) {
		t.Fatal("批量读取误判了子键中的删除标记", err)
	}
	if err := handler.HandleDelayTask(ctx, item); err == nil {
		t.Fatal("未报告子键损坏")
	}
	if got, ok, err := mongo.LoadDocument(ctx, r.spec, r.key); err != nil || !ok || got["name"] != "next" {
		t.Fatal("损坏子键触发整条删除", got, err)
	}
	if err := c.Del(ctx, key+":items").Err(); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyDelete(ctx, r.spec, r.key); err != nil {
		t.Fatal("缺键不应阻止显式删除修复", err)
	}
	if n, err := c.Exists(ctx, key, key+"@v", key+":items", idx).Result(); err != nil || n != 0 {
		t.Fatal("删除修复残留热数据或索引", n, err)
	}
	if _, found, err := mongo.LoadDocument(ctx, r.spec, r.key); err != nil || found {
		t.Fatal("删除修复残留 Mongo 数据", err)
	}
}

// 在 Mongo 已确认、Redis 尚未收尾的边界注入故障。
type deleteHook struct {
	storage.DeleteApplier
	after func() error
}

func (d deleteHook) ApplyDelete(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) error {
	if err := d.DeleteApplier.ApplyDelete(ctx, spec, key); err != nil {
		return err
	}
	return d.after()
}

func TestIndexedDeletionLockLoss(t *testing.T) {
	ctx := t.Context()
	c := commitRedis(t)
	prefix := fmt.Sprintf("tx:st5:%d", time.Now().UnixNano())
	r, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	hot := mustRedisAdapter(t, client)
	probe := &fusionScriptProbe{client: &client}
	store := fusionStore(t, probe, prefix)
	cold := &failingDeleteMongo{DocumentLoader: mongo, VersionedDocumentReplacer: mongo, delete: deleteHook{mongo, func() error {
		return c.Set(ctx, key+"@lock", "successor", time.Minute).Err()
	}}}
	s := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, Hints: fusion.NewIndexedDispatcher(&integrationRecordingDelayQueue{}), RedisLoader: hot, RedisLocker: hot, MongoLoader: cold}
	// 按 ID 修复不依赖正文可解码。索引异常时必须在改动热数据前失败。
	if err := c.Set(ctx, key, "broken", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, idx, "broken-index", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyDelete(ctx, r.spec, r.key); err == nil || c.Get(ctx, key).Val() != "broken" {
		t.Fatal("坏索引导致半删除", err)
	}
	if err := c.Del(ctx, idx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyDelete(ctx, r.spec, r.key); !errors.Is(err, txredis.ErrRecordLockLost) {
		t.Fatal("失锁未报告", err)
	}
	if c.Get(ctx, key+"@lock").Val() != "successor" || c.Get(ctx, key).Val() != "@tx:deleted" || c.ZCard(ctx, idx).Val() != 1 {
		t.Fatal("旧持有者误清新锁或标记")
	}
	if err := c.Del(ctx, key+"@lock").Err(); err != nil {
		t.Fatal(err)
	}
	handler := fusion.NewDelayTaskHandlerWithOptions(types, hot, mongo, fusion.DelayTaskHandlerOptions{Indexed: s.Indexed, RedisLocker: hot})
	if err := handler.HandleDelayTask(ctx, (fusion.DelayedSave{Type: r.spec.Type.Ref, Key: r.key}).Task(time.Now())); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Exists(ctx, key, idx).Result(); err != nil || n != 0 {
		t.Fatal("Mongo 已不存在时未能恢复收尾", n, err)
	}

	// 最终清理已执行但丢失回包，不能把未知结果当成未执行并重新登记删除。
	cold.delete = deleteHook{mongo, func() error {
		probe.dropReply = true
		return nil
	}}
	before := probe.calls
	if err := s.ApplyDelete(ctx, r.spec, r.key); !errors.Is(err, storage.ErrCommitUnknown) || probe.calls-before != 2 {
		t.Fatal("收尾结果未知时重投或误报成功", err, probe.calls-before)
	}
	if n, err := c.Exists(ctx, key, idx).Result(); err != nil || n != 0 {
		t.Fatal("收尾应已实际完成", n, err)
	}
}

// 主动打破维护窗口前提，复现已经开始的首次 Mongo 插入越过删除边界。
func TestIndexedDeletionLateInsert(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c := commitRedis(t)
	prefix := fmt.Sprintf("tx:st5:%d", time.Now().UnixNano())
	r, types, mongo := indexedMongoRoot(t, prefix)
	key := prefix + ":Role:{1001}"
	idx := commitKeys(t, c, prefix, key)
	client := txgoredis.NewClient(c)
	hot := mustRedisAdapter(t, client)
	store := fusionStore(t, client, prefix)
	lock := lockFusionRoot(t, c, r)
	item, err := store.Create(ctx, r.spec, r.key, map[string]any{"roleId": int64(1001), "name": "late"}, lock)
	if err != nil {
		t.Fatal(err)
	}
	if err := lock.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	rev, err := c.Get(ctx, key+"@v").Result()
	if err != nil {
		t.Fatal(err)
	}
	s := fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, Hints: fusion.NewIndexedDispatcher(&integrationRecordingDelayQueue{}), RedisLoader: hot, RedisLocker: hot, MongoLoader: mongo}
	block := &integrationBlockingDocumentReplacer{delegate: mongo, entered: make(chan struct{}), release: make(chan struct{})}
	handler := fusion.NewDelayTaskHandlerWithOptions(types, hot, block, fusion.DelayTaskHandlerOptions{Indexed: s.Indexed, RedisLocker: hot})
	// 经过真正的领取和退避结算。即使调度器成功登记重试，核查信息也必须独立可见。
	logs := captureFusionLogs(t)
	stats := new(task.SaveStats)
	queue := taskredis.NewBackend(client, taskredis.Options{Stats: stats, Prefix: prefix + ":save", BucketCount: 1})
	testSaveBucket(t, c, prefix+":save", 0, 1)
	if err := queue.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	var handleErr error
	worker := fusion.NewSchedulerWithOptions(queue, fusion.SchedulerOptions{Stats: stats, Handler: fusion.DelayTaskHandlerFunc(func(ctx context.Context, item task.DelayTask) error {
		handleErr = handler.HandleDelayTask(ctx, item)
		return handleErr
	})})
	done := make(chan error, 1)
	go func() { _, err := worker.RunOnce(ctx, item.DueAt); done <- err }()
	select {
	case <-block.entered:
	case err := <-done:
		t.Fatal("未进入首次插入", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := c.Del(ctx, key+"@lock").Err(); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyDelete(ctx, r.spec, r.key); err != nil {
		t.Fatal(err)
	}
	close(block.release)
	if err := <-done; err != nil || stats.Retried.Load() != 1 {
		t.Fatal("失锁后应由当前租约登记退避", err, stats)
	}
	if !errors.Is(handleErr, txredis.ErrRecordLockLost) || !strings.Contains(handleErr.Error(), "revision="+rev) {
		t.Fatal("迟到插入缺少失锁和修订证据", handleErr)
	}
	if got := logs.Records(); len(got) != 1 || !recordHasStringAttr(got[0], "revision", rev) || !recordHasStringAttr(got[0], "stage", "confirm") || !recordHasInt64Attr(got[0], "taskID", 1001) || !recordAttrContains(got[0], "err", txredis.ErrRecordLockLost.Error()) {
		t.Fatal("真实确认失锁应留下可检索的记录身份、修订和原因", got)
	}
	if err := handler.HandleDelayTask(ctx, item); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Exists(ctx, key, idx).Result(); err != nil || n != 0 {
		t.Fatal("迟到任务重新生成了热记录或 Dirty", n, err)
	}
	if doc, ok, err := mongo.LoadDocument(ctx, r.spec, r.key); err != nil || !ok || doc["name"] != "late" {
		t.Fatal("应留待人工复核，不能自动再删", doc, err)
	}
}
