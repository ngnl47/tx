package tests

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/server"
	"github.com/ngnl47/tx/storage"
	storageconfig "github.com/ngnl47/tx/storage/config"
	"github.com/ngnl47/tx/storage/fusion"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	taskredis "github.com/ngnl47/tx/storage/task/redis"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/mongo"
)

// 复用存储夹具，只有创建视图可以独立标脏。
type kernelRoot struct{ *persistentNewRoot }

func (*kernelRoot) FusionDomain() string { return "role" }
func (v *kernelRoot) FusionCreateStore() storage.ChangeStore {
	view := *v.storageIntegrationStore
	return &view
}

// 测试服务独立拥有一个最终快照。它的 Flush 失败与同步 Fusion 提交分开判定。
type kernelService struct {
	flush func(context.Context) error
	stop  func(context.Context) error
}

func (*kernelService) Init(context.Context) error        { return nil }
func (s *kernelService) Flush(ctx context.Context) error { return s.flush(ctx) }
func (s *kernelService) Stop(ctx context.Context) error  { return s.stop(ctx) }

// Actor 在排水前接纳独立 Submit。让事务在 Actor 退出后创建 Fusion 根，
// 再让最终快照及退出确认分别失败，验证宿主逐阶段保留依赖、复用已完成的结果。
func TestKernelFusionShutdown(t *testing.T) {
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	data, save, mongoURI := os.Getenv("TX_ST2_REDIS_URI"), os.Getenv("TX_ST3_SAVE_URI"), os.Getenv("TX_MONGO_URI")
	if etcd == "" || addr == "" || data == "" || save == "" || mongoURI == "" || os.Getenv("TX_ST2_CLUSTER_ADDR") != "" {
		t.Skip("需要专用 etcd、定位 Redis、数据和 Save 单机 Redis、MongoDB")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	await := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	ns := "tx-kernel-" + rand.Text()
	network := cluster.Config{BufferBytes: 4096, Namespace: ns, Endpoints: []string{etcd}, RedisURL: "redis://" + addr + "/13"}
	observerCluster, err := network.Open(ctx)
	check(err)
	defer func() { check(observerCluster.Close()) }()
	var host *cluster.Resources
	var n *actor.Node
	var k *actor.Kind
	var nid string
	positions := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	defer positions.Close()
	defer func() {
		check(positions.Del(context.Background(), ns+":locate:user:1001:node", ns+"/normal-exits/"+nid).Err())
	}()
	observer := commitRedis(t)
	role, types, cold := indexedMongoRoot(t, ns)
	key, final := ns+":Role:{1001}", ns+":snapshot"
	index := commitKeys(t, observer, ns, key)
	defer observer.Del(context.Background(), final)
	check(observer.Set(ctx, final, "占位", 0).Err())
	saveOpts, err := redis.ParseURL(save)
	check(err)
	queue := redis.NewClient(saveOpts)
	t.Cleanup(func() { _ = queue.Close() })
	bucket := testSaveBucket(t, queue, ns+":save", 0, 1)
	cfg := server.Config{AppID: ns, Cluster: network}
	cfg.Storage.Redis = storageconfig.NewRedisConfig(map[string]string{"main": data, "fusion": save})
	cfg.Storage.MongoDB = storageconfig.NewRouteTableConfig(map[string]storageconfig.RouteTarget{"main": {Rules: []storageconfig.RouteRule{{Shards: []string{mongoURI + "/tx_storage_integration"}}}}})
	cfg.Runtime.Health = server.HealthConfig{Interval: time.Hour, Timeout: time.Second}
	cfg.Runtime.Fusion.DirtyNamespace = ns
	cfg.Runtime.DelayTask = server.DelayTaskConfig{Prefix: ns + ":save", Buckets: 1}

	closing, started := make(chan struct{}), make(chan struct{})
	resume, commit := make(chan struct{}), make(chan struct{})
	finishActor := sync.OnceFunc(func() { close(resume) })
	finishSubmit := sync.OnceFunc(func() { close(commit) })
	var exec txn.Executor
	var future *txn.Future
	method := func(c actor.Context, _ any) ([]byte, error) {
		f, err := exec.Submit(c.Context(), entityProcedure(func(tx *txn.Tx) error {
			close(started)
			<-commit
			return txn.Create(tx.Context(), &kernelRoot{&persistentNewRoot{&fusionProcedureStore{storageIntegrationStore: role}}})
		}))
		if err == nil {
			future = f
			<-resume
		}
		return nil, err
	}
	service := &kernelService{}
	var redisDB redis.Cmdable
	var mongoDB *mongo.Database
	alive := func(ctx context.Context) error {
		return errors.Join(redisDB.Ping(ctx).Err(), mongoDB.Client().Ping(ctx, nil))
	}
	flushes, stops := 0, 0
	service.flush = func(ctx context.Context) error {
		flushes++
		if n.State() != cluster.Shut || future == nil {
			return errors.New("Node 尚未退出就冲刷快照")
		}
		select {
		case <-future.Done():
		default:
			return errors.New("Submit 尚未完成就冲刷快照")
		}
		if err := future.Await(ctx); err != nil {
			return err
		}
		if err := alive(ctx); err != nil {
			return err
		}
		return redisDB.HSet(ctx, final, "id", 1001).Err()
	}
	confirmCtx, cancelConfirm := context.WithCancel(ctx)
	defer cancelConfirm()
	service.stop = func(ctx context.Context) error {
		stops++
		if flushes != 2 {
			return errors.New("服务提前收尾或重复冲刷")
		}
		if err := alive(ctx); err != nil {
			return err
		}
		// 仅终止本轮关闭，令确认标记写入失败。后续 Stop 必须从真实确认阶段继续。
		cancelConfirm()
		return nil
	}
	app, err := server.New(cfg).GeneratedData(types).CMods(server.NewCModFusionProcedure()).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode, server.CModCluster, server.CModProcedure, server.CModRedisStorage, server.CModMongoStorage, server.CModFusionStorage}},
		Factory: func(c server.Context) (server.Service, error) {
			host = c.CModCluster()
			n = c.CModNode()
			nid = n.ID()
			if err := n.OnClose(func() { close(closing) }); err != nil {
				return nil, err
			}
			var err error
			k, err = n.RegisterActorKind("role", 1, nil)
			if err != nil {
				return nil, err
			}
			if err := k.AddMethod(1, method); err != nil {
				return nil, err
			}
			exec = c.CModProcedure()
			redisDB, err = c.CModRedisStorage().Clients().Client("main")
			if err != nil {
				return nil, err
			}
			mongoDB, err = c.CModMongoStorage().MongoDatabase(ctx, "main", int64(1001))
			return service, err
		},
	}).Build()
	check(err)
	check(app.Start(ctx, server.RunOptions{Services: []string{"game"}}))
	defer func() {
		if t.Failed() {
			_ = app.Stop(context.Background())
		}
	}()
	defer finishSubmit()
	defer finishActor()
	check(n.BindLocal(ctx, 1001))
	a, _, err := k.Activate(ctx, 1001)
	check(err)
	results := make(chan actor.Result, 1)
	check(a.Submit(ctx, 1001, 1, nil, func(out actor.Result) { results <- out }))
	await(started)
	stopping := make(chan error, 1)
	go func() { stopping <- app.Stop(ctx) }()
	await(closing)
	if n.State() != cluster.Hang {
		t.Fatal("未等待执行中的 Actor")
	}
	check(alive(ctx))
	finishActor()
	await(a.Done())
	if out := <-results; out.State != actor.Returned || out.Err != nil {
		t.Fatal("已开工调用未正常返回", out)
	}
	// 等宿主真正关闭根事务准入，再放行已接纳的 Submit。
	for {
		err := exec.Call(ctx, entityProcedure(func(*txn.Tx) error { return nil }))
		if errors.Is(err, lifecycle.ErrDraining) {
			break
		}
		check(err)
		select {
		case err := <-stopping:
			t.Fatal("Submit 结束前 Stop 已返回", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if n.State() != cluster.Shut {
		t.Fatal("Node 尚未退出就封闭了根事务准入")
	}
	check(alive(ctx))
	finishSubmit()
	if err := <-stopping; err == nil || !strings.Contains(err.Error(), "WRONGTYPE") || flushes != 1 || stops != 0 {
		t.Fatalf("首轮快照失败未保留资源 %v，冲刷 %d，收尾 %d", err, flushes, stops)
	}
	retained := func() {
		t.Helper()
		check(alive(ctx))
		confirmed, e := host.Confirmed(ctx, nid)
		check(e)
		bound, e := host.Locator.LocateNode(ctx, 1001, "game")
		check(e)
		// 从仍在使用的进程级资源核对登记及归属。
		members, e := host.Registry.Services(ctx, cluster.Node)
		check(e)
		if confirmed || bound != nid || len(members) != 1 || members[0].ID != nid {
			t.Fatal("提前确认退出、清除归属或注销节点", confirmed, bound, members)
		}
	}
	client := txgoredis.NewClient(observer)
	hot := fusionStore(t, &client, ns)
	pending := func() string {
		t.Helper()
		doc, rev, err := hot.Load(ctx, role.spec, role.key)
		if err != nil || rev == "" || doc["name"] != "storage-integration" {
			t.Fatal("异步创建的正文或修订错误", doc, rev, err)
		}
		if count, e := observer.ZCard(ctx, index).Result(); e != nil || count != 1 {
			t.Fatal("提交未保留 Dirty", count, e)
		}
		return rev
	}
	retained()
	rev := pending()
	check(observer.Del(ctx, final).Err())
	if err := app.Stop(confirmCtx); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "正常退出") || stops != 1 {
		t.Fatal("退出确认错误未传回", err)
	}
	retained()
	if pending() != rev {
		t.Fatal("重试快照时重复提交了 Fusion 根")
	}
	if v, e := observer.HGet(ctx, final, "id").Result(); v != "1001" || e != nil {
		t.Fatal("未成功冲刷快照", v, e)
	}
	if count, e := queue.ZCard(ctx, bucket+"due").Result(); e != nil || count != 1 {
		t.Fatal("未登记延迟写回", count, e)
	}
	check(app.Stop(ctx))
	ok, err := observerCluster.Confirmed(ctx, nid)
	check(err)
	status, found := app.ServiceStatus("game")
	if !ok || stops != 1 || flushes != 2 || !found || status.State != lifecycle.ServiceStopped || status.Failure != nil {
		t.Fatal("未按失败阶段恢复或未完成退出")
	}
	if _, e := host.Confirmed(ctx, nid); !errors.Is(e, redis.ErrClosed) {
		t.Fatalf("宿主退出后集群连接仍可借用: %v", e)
	}
	if !errors.Is(redisDB.Ping(ctx).Err(), redis.ErrClosed) || !errors.Is(mongoDB.Client().Ping(ctx, nil), mongo.ErrClientDisconnected) {
		t.Fatal("依赖未随宿主关闭")
	}
	if m, e := observerCluster.Registry.Services(ctx, cluster.Node); e != nil || len(m) != 0 {
		t.Fatal("Node 退出后登记残留", m, e)
	}
	if pending() != rev {
		t.Fatal("重试退出确认改变了修订")
	}
	// 退出确认只说明本进程已收尾。用另一组连接领取实际留下的任务，单独验证最终落盘。
	adapter := mustRedisAdapter(t, client)
	backend := taskredis.NewBackend(txgoredis.NewClient(queue), taskredis.Options{Prefix: ns + ":save", BucketCount: 1})
	handler := fusion.NewDelayTaskHandlerWithOptions(types, adapter, cold, fusion.DelayTaskHandlerOptions{
		Indexed: fusion.IndexedStores{"main": hot}, RedisLocker: adapter, DelayedSaveQueue: fusion.NewTaskQueue(backend)})
	scheduler := fusion.NewSchedulerWithOptions(backend, fusion.SchedulerOptions{Handler: handler})
	if got, err := scheduler.RunOnce(ctx, time.Now().Add(time.Hour)); err != nil || got != 1 {
		t.Fatal("退出后未能执行原 Save 任务", got, err)
	}
	if doc, found, e := cold.LoadDocument(ctx, role.spec, role.key); e != nil || !found || doc["name"] != "storage-integration" {
		t.Fatal("MongoDB 读回错误", doc, e)
	}
	if count, err := observer.ZCard(ctx, index).Result(); err != nil || count != 0 {
		t.Fatal("写回完成后仍有 Dirty", count, err)
	}
	if count, err := queue.Exists(ctx, testSaveKeys(bucket)...).Result(); err != nil || count != 0 {
		t.Fatal("写回成功后仍有 Save 状态", count, err)
	}
}
