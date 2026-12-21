package tests

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/entitycache"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
	storageconfig "github.com/ngnl47/tx/storage/config"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/mongo"
)

type kernelInstance struct {
	CMods struct {
		Cluster   *cluster.Resources
		Redis     server.RedisStorage
		Mongo     server.MongoStorage
		Fusion    server.FusionStorage
		Procedure txn.Executor
	}
	initErr, startErr error
	cache             *entitycache.Access
	redis             redis.Cmdable
	mongo             *mongo.Client
	stops             int
	stopErr           error
}

func (s *kernelInstance) Init(ctx context.Context) error {
	var err error
	if s.cache, err = txruntime.EntityCache(ctx); err != nil {
		return err
	}
	if s.redis, err = s.CMods.Redis.Clients().Client("main"); err != nil {
		return err
	}
	db, err := s.CMods.Mongo.MongoDatabase(ctx, "main", int64(1001))
	if err != nil {
		return err
	}
	s.mongo = db.Client()
	if s.CMods.Fusion.FusionReader() == nil || s.CMods.Procedure == nil {
		return errors.New("Fusion 读入口或默认事务执行器未装配")
	}
	if err := s.alive(ctx); err != nil {
		return err
	}
	return s.initErr
}

func (s *kernelInstance) alive(ctx context.Context) error {
	_, err := s.CMods.Cluster.Confirmed(ctx, "probe")
	return errors.Join(err, s.redis.Ping(ctx).Err(), s.mongo.Ping(ctx, nil))
}

func (s *kernelInstance) Start(context.Context) error { return s.startErr }

func (s *kernelInstance) Stop(ctx context.Context) error {
	s.stops++
	if s.mongo != nil {
		s.stopErr = s.alive(ctx)
	}
	return s.stopErr
}

// 同一进程使用同一组地址，每个服务仍须独占资源。故障路径在 Start 返回时核验，
// 避免测试自己补一次 Stop 掩盖初始化回滚遗漏。
func TestKernelInstanceResources(t *testing.T) {
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	data, save, mongoURI := os.Getenv("TX_ST2_REDIS_URI"), os.Getenv("TX_ST3_SAVE_URI"), os.Getenv("TX_MONGO_URI")
	if etcd == "" || addr == "" || data == "" || save == "" || mongoURI == "" || os.Getenv("TX_ST2_CLUSTER_ADDR") != "" {
		t.Skip("需要专用 etcd、定位 Redis、数据和 Save 单机 Redis、MongoDB")
	}
	for _, stage := range []string{"stop", "init", "start"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ns := "tx-instances-" + rand.Text()
			_, types, _ := indexedMongoRoot(t, ns)
			cfg := server.Config{AppID: ns, Cluster: cluster.Config{
				BufferBytes: 4096, Namespace: ns, Endpoints: []string{etcd}, RedisURL: "redis://" + addr + "/13",
			}}
			cfg.Storage.Redis = storageconfig.NewRedisConfig(map[string]string{"main": data, "fusion": save})
			cfg.Storage.MongoDB = storageconfig.NewRouteTableConfig(map[string]storageconfig.RouteTarget{"main": {Rules: []storageconfig.RouteRule{{Shards: []string{mongoURI + "/tx_storage_integration"}}}}})
			cfg.Runtime.Health = server.HealthConfig{Interval: time.Hour, Timeout: time.Second}
			cfg.Runtime.Fusion.DirtyNamespace = ns
			cfg.Runtime.DelayTask = server.DelayTaskConfig{Prefix: ns + ":save", Buckets: 1}
			registration := func(name string, service *kernelInstance) server.ServiceRegistration {
				return server.ServiceRegistration{Spec: server.ServiceSpec{Name: name, Requires: []cmod.Requirement{
					cmod.Require("due-cluster"), cmod.Require("redis-storage"), cmod.Require("mongo-storage"),
					cmod.Require("fusion-storage"), cmod.Require("procedure"),
				}}, Instance: service}
			}
			game, sched := &kernelInstance{}, &kernelInstance{}
			failure := errors.New("第二实例启动故障")
			switch stage {
			case "init":
				sched.initErr = failure
			case "start":
				sched.startErr = failure
			}
			app, err := server.New(cfg).GeneratedData(types).Services(
				registration("game", game), registration("sched", sched),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(ctx, server.RunOptions{Services: []string{"game", "sched"}})
			if err == nil {
				t.Cleanup(func() { _ = app.Stop(context.Background()) })
			}
			if stage == "stop" {
				if err != nil {
					t.Fatal(err)
				}
				waitInstanceProcedures(t, ctx, app, game, sched)
			} else if !errors.Is(err, failure) {
				t.Fatal("未回传第二实例的启动错误", err)
			}
			for name, shared := range map[string]bool{
				"Cluster":     game.CMods.Cluster == sched.CMods.Cluster,
				"Redis":       game.redis == sched.redis,
				"Mongo":       game.mongo == sched.mongo,
				"Fusion":      game.CMods.Fusion == sched.CMods.Fusion,
				"Procedure":   game.CMods.Procedure == sched.CMods.Procedure,
				"EntityCache": game.cache == sched.cache,
			} {
				if shared {
					t.Errorf("两个服务共用了 %s", name)
				}
			}
			for name, s := range map[string]*kernelInstance{"game": game, "sched": sched} {
				_, clusterErr := s.CMods.Cluster.Confirmed(ctx, "probe")
				_, cacheErr := s.cache.Stats(ctx)
				redisErr, mongoErr := s.redis.Ping(ctx).Err(), s.mongo.Ping(ctx, nil)
				if s.stops != 1 || s.stopErr != nil || !errors.Is(clusterErr, redis.ErrClosed) || !errors.Is(cacheErr, entitycache.ErrManagementClosed) ||
					!errors.Is(redisErr, redis.ErrClosed) || !errors.Is(mongoErr, mongo.ErrClientDisconnected) {
					t.Errorf("%s 收尾异常，Stop %d 次返回 %v，Cluster %v，缓存 %v，Redis %v，Mongo %v", name, s.stops, s.stopErr, clusterErr, cacheErr, redisErr, mongoErr)
				}
			}
		})
	}
}

// 按实际封闭准入的顺序逐个放行，既不限定服务先后，也不要求同时关闭两个事务入口。
func waitInstanceProcedures(t *testing.T, ctx context.Context, app *server.Server, services ...*kernelInstance) {
	t.Helper()
	pending := make(map[*kernelInstance]func())
	for _, s := range services {
		release, started := make(chan struct{}), make(chan struct{})
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()
		f, err := s.CMods.Procedure.Submit(ctx, entityProcedure(func(*txn.Tx) error {
			close(started)
			<-release
			return s.alive(ctx)
		}))
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		pending[s] = func() {
			resume()
			if err := f.Await(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	done := make(chan error, 1)
	go func() { done <- app.Stop(ctx) }()
	for len(pending) > 0 {
		select {
		case err := <-done:
			t.Fatal("仍有事务未完成就返回 Stop", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
		for s, finish := range pending {
			err := s.CMods.Procedure.Call(ctx, entityProcedure(func(*txn.Tx) error { return nil }))
			if errors.Is(err, lifecycle.ErrDraining) {
				finish()
				delete(pending, s)
			} else if err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
