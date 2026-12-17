package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/storage"
	txredis "github.com/ngnl47/tx/storage/redis"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/ngnl47/tx/storage/task"
	redis "github.com/redis/go-redis/v9"
)

// 只触碰本轮临时前缀。单机或代理使用 URI，原生分槽独立指定一个种子地址。
func commitRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	var c redis.UniversalClient
	if addr := os.Getenv("TX_ST2_CLUSTER_ADDR"); addr != "" {
		c = redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}, MaxRetries: -1, MaxRedirects: -1})
	} else if uri := os.Getenv("TX_ST2_REDIS_URI"); uri != "" {
		opts, err := redis.ParseURL(uri)
		if err != nil {
			t.Fatal("无效的 ST2 Redis URI")
		}
		opts.MaxRetries = -1
		c = redis.NewClient(opts)
	} else {
		t.Skip("指定 TX_ST2_REDIS_URI 或 TX_ST2_CLUSTER_ADDR 验证同槽提交")
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func commitKeys(t *testing.T, c redis.UniversalClient, prefix string, roots ...string) string {
	t.Helper()
	idx := prefix + ":dirty:v1:{s21366}"
	keys := []string{idx}
	for _, k := range roots {
		keys = append(keys, k, k+":items", k+"@v", k+"@lock")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := c.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})
	return idx
}

func TestFusionCommitClusterSlots(t *testing.T) {
	if os.Getenv("TX_ST2_CLUSTER_ADDR") == "" {
		t.Skip("需要原生 Redis Cluster")
	}
	c := commitRedis(t)
	ctx := t.Context()
	slots, err := c.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	owners := map[string]bool{}
	for _, s := range slots {
		owners[s.Nodes[0].Addr] = true
	}
	if len(owners) < 2 {
		t.Fatal("只有一个槽位所有者")
	}
	for key, want := range map[string]int64{"role:{1001}": 15391, "role:{1001}:items": 15391, "tx:dirty:v1:{s21366}": 15391, "legion:{1002}": 3196, "tx:dirty:v1:{s21365}": 3196} {
		if slot, err := c.ClusterKeySlot(ctx, key).Result(); err != nil || slot != want {
			t.Fatalf("%s 实际槽 %d %v", key, slot, err)
		}
	}
	err = c.Eval(ctx, "return 1", []string{"tx:st2:{1001}", "tx:st2:{1002}"}).Err()
	if !redis.HasErrorPrefix(err, "CROSSSLOT") {
		t.Fatalf("跨槽未拒绝 %v", err)
	}
	t.Logf("实际主分片 %d，槽 15391 和 3196 均与预期一致", len(owners))
}

func TestFusionCommitScriptCache(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	// 使用唯一脚本制造冷启动，不清理共享脚本缓存。
	src := fmt.Sprintf("return ARGV[1] -- tx-st2-%d", time.Now().UnixNano())
	hash := redis.NewScript(src).Hash()
	keys := []string{"tx:st2:{1001}", "tx:st2:{s21366}"}
	if err := c.EvalSha(ctx, hash, keys, "cold").Err(); !redis.HasErrorPrefix(err, "NOSCRIPT") {
		t.Fatalf("首次查询脚本 %v", err)
	}
	run, err := txgoredis.NewClient(c).PrepareScript(src)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := run(ctx, keys, "fallback"); err != nil || got != "fallback" {
		t.Fatalf("脚本回退 %q %v", got, err)
	}
	if got, err := c.EvalSha(ctx, hash, keys, "warm").Result(); err != nil || got != "warm" {
		t.Fatalf("脚本缓存命中 %v %v", got, err)
	}
}

func lockFusionRoot(t *testing.T, c redis.UniversalClient, r *storageIntegrationStore) storage.RecordLock {
	t.Helper()
	lock, err := mustRedisAdapter(t, txgoredis.NewClient(c)).LockRecord(t.Context(), r.spec, r.key, storage.LockOptions{TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	return lock
}

func TestFusionCommitPreservesJSONContainers(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("tx:st11:%d", time.Now().UnixNano())
	key := prefix + ":Role:{1001}"
	commitKeys(t, c, prefix, key)
	f := fusionStore(t, txgoredis.NewClient(c), prefix)
	role := fusionRoot(prefix, "Role", 1001)
	// 只修改嵌套字段，旁边的对象、数组及安全整数都必须经得起整份文档重编码。
	const root = `{"roleId":1001,"rankInfo":{"level":1,"labels":{"__arr":1,"1":9007199254740991},"queue":[{},[],null,{"__arr":0}]}}`
	if err := c.MSet(ctx, key, root, key+":items", "{}", key+"@v", "1").Err(); err != nil {
		t.Fatal(err)
	}
	role.changes = recordedChanges{{Path: changePath(fieldNode(5), fieldNode(6)), Op: change.OpSet}}
	role.values[5] = int64(2)
	if _, err := f.Commit(ctx, storage.FusionUpdate{Domain: "role", Store: role, Revision: "1"}); err != nil {
		t.Fatal(err)
	}
	doc, _, err := f.Load(ctx, role.spec, role.key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(doc["rankInfo"])
	const want = `{"labels":{"1":9007199254740991,"__arr":1},"level":2,"queue":[{},[],null,{"__arr":0}]}`
	if err != nil || string(got) != want {
		t.Fatalf("局部更新后 rankInfo = %s，期望 %s，err=%v", got, want, err)
	}
}

func TestFusionCommitAtomic(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("tx:st2:%d", time.Now().UnixNano())
	mainKey := prefix + ":Role:{1001}"
	bagKey := prefix + ":Bag:{1001}:2002"
	idx := commitKeys(t, c, prefix, mainKey, bagKey)
	client := txgoredis.NewClient(c)
	probe := &fusionScriptProbe{client: &client}
	f := fusionStore(t, probe, prefix)
	role, bag := fusionRoot(prefix, "Role", 1001), fusionRoot(prefix, "Bag", 2002)
	// 两个独立根的记录 ID 可以不同，一致性域由相同的 RoleId 确定。
	bag.spec.Redis.IDField, bag.spec.Mongo.IDField = "BagId", "BagId"
	bag.key.ShardKey = int64(1001)
	before := map[string]any{"roleId": int64(1001), "name": "before", "rankInfo": 7, "items": map[string]any{"1001": 1, "1002": 2}}
	load := func(r *storageIntegrationStore) (map[string]any, string) {
		t.Helper()
		beforeCalls := probe.calls
		doc, rev, err := f.Load(ctx, r.spec, r.key)
		if err != nil || rev == "" || probe.calls != beforeCalls+1 {
			t.Fatalf("加载 %v %v，脚本次数 %d", rev, err, probe.calls-beforeCalls)
		}
		return doc, rev
	}
	for _, r := range []*storageIntegrationStore{role, bag} {
		lock := lockFusionRoot(t, c, r)
		if err := f.Backfill(ctx, r.spec, r.key, before, lock); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Create(ctx, r.spec, r.key, before, lock); !errors.Is(err, txredis.ErrRecordExists) {
			t.Fatalf("重复创建 %v", err)
		}
		if err := lock.Unlock(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := c.Exists(ctx, idx).Result(); err != nil || n != 0 {
		t.Fatalf("干净回填误建索引 %d %v", n, err)
	}
	_, av := load(role)
	_, bv := load(bag)
	a := storage.FusionUpdate{Domain: "role", Store: role, Revision: av}
	b := storage.FusionUpdate{Domain: "role", Store: bag, Revision: "9223372036854775806"}
	role.changes = recordedChanges{
		{Path: changePath(fieldNode(changeFieldName)), Op: change.OpSet},
		{Path: changePath(intKeyNode(changeFieldItems, 1001)), Op: change.OpDelete},
	}
	role.values[changeFieldName] = ""
	unchanged := func(want error) {
		t.Helper()
		if hints, err := f.Commit(ctx, a, b); !errors.Is(err, want) || len(hints) != 0 {
			t.Fatalf("提交 err=%v，预期 %v，任务 %v", err, want, hints)
		}
		doc, v := load(role)
		if v != av || doc["name"] != "before" || len(doc["items"].(map[string]any)) != 2 || !role.HasChanges() {
			t.Fatalf("部分提交 %v %v", v, doc)
		}
		if n, err := c.Exists(ctx, idx).Result(); n != 0 || err != nil {
			t.Fatalf("失败写入 Dirty %d %v", n, err)
		}
	}
	unchanged(txredis.ErrRevisionConflict)
	b.Revision = bv
	// 第二根在读后丢失子键。修改该子键或仅修改其他字段都不能提交第一根。
	items, err := c.GetDel(ctx, bagKey+":items").Result()
	if err != nil {
		t.Fatal(err)
	}
	unchanged(txredis.ErrOrphanedRecord)
	bag.ClearChanges()
	bag.SetName("only main")
	unchanged(txredis.ErrOrphanedRecord)
	if err = c.Set(ctx, bagKey+":items", items, time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	body, err := c.Get(ctx, bagKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Set(ctx, bagKey, "@tx:deleted", redis.KeepTTL).Err(); err != nil {
		t.Fatal(err)
	}
	unchanged(storage.ErrDeletionPending)
	if err = c.Set(ctx, bagKey, body, redis.KeepTTL).Err(); err != nil {
		t.Fatal(err)
	}
	bag.changes = recordedChanges{{Path: changePath(fieldNode(5), fieldNode(6)), Op: change.OpSet}}
	bag.values[5] = int64(7)
	unchanged(storage.ErrPathTypeMismatch)
	bag.changes = recordedChanges{{Path: changePath(fieldNode(5)), Op: change.OpDelete}}
	probe.calls = 0
	hints, err := f.Commit(ctx, a, b)
	if err != nil || probe.calls != 1 || len(hints) != 2 || role.HasChanges() || bag.HasChanges() {
		t.Fatalf("双根确认 %v %v，脚本次数 %d", hints, err, probe.calls)
	}
	doc, next := load(role)
	n, _ := strconv.ParseInt(av, 10, 64)
	if next != strconv.FormatInt(n+1, 10) || doc["name"] != "" || len(doc["items"].(map[string]any)) != 1 || doc["items"].(map[string]any)["1001"] != nil {
		t.Fatalf("根或子键修改丢失 %s %v", next, doc)
	}
	if doc, v := load(bag); v == bv || doc["rankInfo"] != nil {
		t.Fatalf("第二根未删除字段 %v", doc)
	}
	for _, key := range []string{mainKey, mainKey + ":items", mainKey + "@v", bagKey, bagKey + ":items", bagKey + "@v"} {
		if ttl, err := c.PTTL(ctx, key).Result(); err != nil || ttl > 720*time.Hour || ttl < 719*time.Hour {
			t.Fatalf("%s 脏期限 %v %v", key, ttl, err)
		}
	}
	if ttl, err := c.PTTL(ctx, idx).Result(); err != nil || ttl != -1 {
		t.Fatalf("索引应常驻 %v %v", ttl, err)
	}
	role.SetName("again")
	role.changes = append(role.changes, recordedChange{Path: changePath(fieldNode(changeFieldItems)), Op: change.OpDelete})
	a.Revision = next
	role.spec.Storage.DelaySave.Duration = 2 * time.Minute
	if more, err := f.Commit(ctx, a); err != nil || len(more) != 0 {
		t.Fatalf("后续更新重复登记 %v %v", more, err)
	}
	if body, err := c.Get(ctx, mainKey+":items").Result(); err != nil || body != "{}" {
		t.Fatalf("移除子文档最后一个字段应保留占位 %q %v", body, err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); err != nil || n != 2 {
		t.Fatalf("Dirty 数量 %d %v", n, err)
	}
	for i, taskHint := range hints {
		member, err := taskHint.MarshalRecord()
		if err != nil {
			t.Fatal(err)
		}
		var parsed task.DelayTask
		want := []storage.RecordKey{role.key, bag.key}[i]
		if err = json.Unmarshal(member, &parsed); err != nil || parsed.Type != taskHint.Type || parsed.ID != want.ID || parsed.ShardKey != want.ShardKey || !parsed.DueAt.IsZero() {
			t.Fatalf("成员 %s %v", member, err)
		}
		score, err := c.ZScore(ctx, idx, string(member)).Result()
		if err != nil || int64(score) != taskHint.DueAt.UnixMilli() {
			t.Fatalf("首次期限被覆盖 %v %v", score, err)
		}
	}
	doc, a.Revision = load(role)
	if doc["name"] != "again" {
		t.Fatal("单根保存未生效")
	}
	// 模拟上轮已清脏。若新一轮首次写入丢失响应，仍应留下可供补漏的成员。
	member, err := hints[0].MarshalRecord()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := c.ZRem(ctx, idx, string(member)).Result(); err != nil || n != 1 {
		t.Fatalf("准备清脏 %d %v", n, err)
	}
	probe.calls, probe.dropReply = 0, true
	role.SetName("lost-reply")
	more, err := f.Commit(ctx, a)
	probe.dropReply = false
	if !errors.Is(err, storage.ErrCommitUnknown) || !errors.Is(err, io.EOF) || len(more) != 0 || probe.calls != 1 || !role.HasChanges() {
		t.Fatalf("丢失回包 %v，发送 %d", err, probe.calls)
	}
	if err := c.ZScore(ctx, idx, string(member)).Err(); err != nil {
		t.Fatalf("丢失回包后未登记 Dirty %v", err)
	}
	if doc, rev := load(role); doc["name"] != "lost-reply" || rev != strconv.FormatInt(n+3, 10) {
		t.Fatalf("丢失回包后读回 %s %v", rev, doc)
	}
}

func TestFusionCommitGeneration(t *testing.T) {
	c := commitRedis(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("tx:st2:%d", time.Now().UnixNano())
	idx := commitKeys(t, c, prefix, prefix+":Role:{1001}")
	f := fusionStore(t, txgoredis.NewClient(c), prefix)
	role := fusionRoot(prefix, "Role", 1001)
	key := prefix + ":Role:{1001}"
	old := lockFusionRoot(t, c, role)
	doc := map[string]any{"roleId": 1001, "name": "cold"}
	if err := c.Del(ctx, key+"@lock").Err(); err != nil {
		t.Fatal(err)
	}
	lease := lockFusionRoot(t, c, role)
	defer func() {
		if err := lease.Unlock(ctx); err != nil {
			t.Error(err)
		}
	}()
	if _, err := f.Create(ctx, role.spec, role.key, doc, old); !errors.Is(err, txredis.ErrRecordLockLost) {
		t.Fatalf("过期创建 %v", err)
	}
	if err := f.Backfill(ctx, role.spec, role.key, doc, old); !errors.Is(err, txredis.ErrRecordLockLost) {
		t.Fatalf("过期回填 %v", err)
	}
	if err := old.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.Backfill(ctx, role.spec, role.key, doc, lease); err != nil {
		t.Fatal(err)
	}
	_, prev, err := f.Load(ctx, role.spec, role.key)
	if err != nil || prev == "" {
		t.Fatal(err)
	}
	// 缩短清洁期限，等待热文档及修订在 Redis 上实际过期。
	for _, k := range []string{key, key + ":items", key + "@v"} {
		if ok, err := c.PExpire(ctx, k, 10*time.Millisecond).Result(); err != nil || !ok {
			t.Fatalf("缩短期限 %s %v", k, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		n, err := c.Exists(ctx, key, key+":items", key+"@v").Result()
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("等待过期 %d %v", n, err)
		}
		if n == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := f.Backfill(ctx, role.spec, role.key, doc, lease); err != nil {
		t.Fatal(err)
	}
	late := storage.FusionUpdate{Domain: "role", Store: role, Revision: prev}
	if _, err := f.Commit(ctx, late); !errors.Is(err, txredis.ErrRevisionConflict) {
		t.Fatalf("旧写者覆盖了回填 %v", err)
	}
	if got, rev, err := f.Load(ctx, role.spec, role.key); err != nil || rev == prev || got["name"] != "cold" {
		t.Fatal("回填后旧修订复用")
	}
	if err := c.Del(ctx, key, key+":items", key+"@v").Err(); err != nil {
		t.Fatal(err)
	}
	hint, err := f.Create(ctx, role.spec, role.key, doc, lease)
	if err != nil || hint.ID != int64(1001) {
		t.Fatalf("创建 %v %v", hint, err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); n != 1 || err != nil {
		t.Fatalf("创建未登记 %v %v", n, err)
	}
	if err := c.Del(ctx, key, key+":items", key+"@v").Err(); err != nil {
		t.Fatal(err)
	}
	if err := f.Backfill(ctx, role.spec, role.key, doc, lease); !errors.Is(err, txredis.ErrOrphanedRecord) {
		t.Fatalf("回填掩盖脏数据缺失 %v", err)
	}
}

// 子进程确认写入后直接退出，无 Save 发布或关闭排水。父进程另建连接回读。
func TestFusionCommitExit(t *testing.T) {
	c := commitRedis(t)
	const marker = "TX_ST2_EXIT_CHILD"
	if prefix := os.Getenv(marker); strings.HasPrefix(prefix, "tx:st2:exit:") {
		role := fusionRoot(prefix, "Role", 1001)
		f := fusionStore(t, txgoredis.NewClient(c), prefix)
		if _, err := f.Create(t.Context(), role.spec, role.key, map[string]any{"roleId": 1001, "name": "ready"}, lockFusionRoot(t, c, role)); err != nil {
			t.Fatal(err)
		}
		os.Exit(43)
	}
	prefix := fmt.Sprintf("tx:st2:exit:%d", time.Now().UnixNano())
	idx := commitKeys(t, c, prefix, prefix+":Role:{1001}")
	exitAfterFusionCreate(t, prefix)
	ctx := t.Context()
	role := fusionRoot(prefix, "Role", 1001)
	f := fusionStore(t, txgoredis.NewClient(c), prefix)
	doc, rev, err := f.Load(ctx, role.spec, role.key)
	if err != nil || doc["name"] != "ready" || rev == "" {
		t.Fatalf("退出后读取 %v %s %v", doc, rev, err)
	}
	if n, err := c.ZCard(ctx, idx).Result(); n != 1 || err != nil {
		t.Fatalf("退出后 Dirty %v %v", n, err)
	}
}

func exitAfterFusionCreate(t *testing.T, prefix string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFusionCommitExit$")
	cmd.Env = append(os.Environ(), "TX_ST2_EXIT_CHILD="+prefix)
	if output, err := cmd.CombinedOutput(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 43 {
		t.Fatalf("子进程 %v %s", err, output)
	}
}
