package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	storageconfig "github.com/ngnl47/tx/storage/config"
	"github.com/ngnl47/tx/storage/fusion"
	txredis "github.com/ngnl47/tx/storage/redis"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/ngnl47/tx/storage/task"
	taskredis "github.com/ngnl47/tx/storage/task/redis"
	redis "github.com/redis/go-redis/v9"
)

// 首读未命中，等锁期间其他实例完成了回填，解锁后又有一次更新。
type coldLoadProbe struct {
	lockCalls, reads int
}

func (p *coldLoadProbe) PrepareScript(string) (txredis.ScriptRunner, error) {
	return func(ctx context.Context, keys []string, args ...any) (string, error) {
		return p.Eval(ctx, "", keys, args...)
	}, nil
}

func (p *coldLoadProbe) Eval(_ context.Context, _ string, keys []string, _ ...any) (string, error) {
	if strings.HasSuffix(keys[0], "@lock") {
		p.lockCalls++
		return "ok", nil
	}
	p.reads++
	switch p.lockCalls {
	case 0:
		return "", nil
	case 1:
		return `{"name":"filled"}`, nil
	}
	return "2\n" + `{"name":"latest"}`, nil
}

func TestLoadFusionColdReadOrder(t *testing.T) {
	probe := &coldLoadProbe{}
	stores, err := txredis.NewStores(map[string]txredis.LuaClient{"main": probe})
	if err != nil {
		t.Fatal(err)
	}
	store, err := stores.Fusion("main", "tx", fusion.Config{})
	if err != nil {
		t.Fatal(err)
	}
	mongo := &recordingLoader{}
	rt := New(t.Context())
	rt.fusion = fusion.Strategy{Indexed: fusion.IndexedStores{"main": store}, RedisLocker: stores, MongoLoader: mongo}
	spec := meta.TypeSpec{
		Type:    meta.Type{Ref: meta.TypeRef{FullName: "data.Role"}},
		Storage: meta.StorageSpec{Mode: meta.StorageModeFusion},
		Redis:   &meta.RedisSpec{Key: "role", Route: meta.RouteSpec{Type: "main"}},
		Mongo:   &meta.MongoSpec{},
	}
	doc, rev, err := rt.LoadFusion(t.Context(), spec, storage.RecordKey{ID: int64(1001)})
	if err != nil || doc["name"] != "latest" || rev != "2" || probe.lockCalls != 2 || mongo.calls != 0 || probe.reads != 3 {
		t.Fatalf("应仅首读、锁内复查、成对重读，读取 %d 次，锁操作 %d 次，Mongo %d 次，结果 %v %q %v", probe.reads, probe.lockCalls, mongo.calls, doc, rev, err)
	}
}

// 在旧处理者等待记录锁时让另一消费者接管，随后向旧处理者返回取锁失败。
type lateSaveLock func() error

func (fail lateSaveLock) LockRecord(context.Context, meta.TypeSpec, storage.RecordKey, storage.LockOptions) (storage.RecordLock, error) {
	return nil, fail()
}

func TestIndexedSchedulerLostLease(t *testing.T) {
	uri := os.Getenv("TX_ST3_SAVE_URI")
	if uri == "" {
		t.Skip("需独立 Save Redis URI")
	}
	opt, err := redis.ParseURL(uri)
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opt)
	defer c.Close()
	types := meta.NewRegistry()
	if err := types.RegisterType(meta.TypeSpec{Type: meta.Type{Ref: meta.TypeRef{Package: "data", Name: "Role"}}}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"completed", "pending", "backoff"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().Truncate(time.Millisecond)
			prefix := fmt.Sprintf("tx:lost:%d", time.Now().UnixNano())
			bucket := prefix + ":0:{s7920}:"
			defer c.Del(ctx, bucket+"due", bucket+"busy", bucket+"token", bucket+"pending", bucket+"attempts", bucket+"payload")
			rt := New(ctx)
			rt.fusion.Indexed = fusion.IndexedStores{}
			rt.delayBackend = taskredis.NewBackend(txgoredis.NewClient(c), taskredis.Options{Prefix: prefix, BucketCount: 1, LeaseTimeout: time.Second})
			item := task.DelayTask{Type: "data.Role", ID: int64(1001), Action: "save", DueAt: now}
			if err := rt.delayBackend.Enqueue(ctx, item); err != nil {
				t.Fatal(err)
			}
			next := now.Add(time.Minute)
			failure := errors.New("旧处理者失败")
			lock := lateSaveLock(func() error {
				// 推进领取时间使旧租约过期。新处理者先完成、登记后续任务或安排失败退避。
				leases, err := rt.delayBackend.ClaimDue(ctx, now.Add(time.Second), 1)
				if err != nil || len(leases) != 1 || leases[0].Attempts != 2 {
					t.Fatalf("新租约 %v %v", leases, err)
				}
				switch mode {
				case "pending":
					item.DueAt = next
					err = rt.delayBackend.Enqueue(ctx, item)
				case "backoff":
					err = rt.delayBackend.Retry(ctx, leases[0], next, failure)
				default:
					err = rt.delayBackend.Complete(ctx, leases[0])
				}
				if err != nil {
					t.Fatal(err)
				}
				return failure
			})
			rt.delayHandler = fusion.NewDelayTaskHandlerWithOptions(types, nil, rt, fusion.DelayTaskHandlerOptions{Indexed: rt.fusion.Indexed, RedisLocker: lock})
			if mode != "completed" {
				rt.delayHandler = healthAwareDelayHandler{storage: rt, next: rt.delayHandler}
			}
			if err := rt.PrepareDelayScheduler(Config{}); err != nil {
				t.Fatal(err)
			}
			_, err = rt.delayWorker.RunOnce(ctx, now)
			if !errors.Is(err, task.ErrLeaseLost) || !errors.Is(err, failure) {
				t.Errorf("应同时报告失租和处理失败，得到 %v", err)
			}
			id := item.IdempotencyKey()
			if mode == "completed" {
				if n, err := c.Exists(ctx, bucket+"due", bucket+"payload").Result(); err != nil || n != 0 {
					t.Fatal("旧处理者复活已完成任务", n, err)
				}
				return
			}
			key := "due"
			if mode == "pending" {
				key = "pending"
			}
			if score, err := c.ZScore(ctx, bucket+key, id).Result(); err != nil || int64(score) != next.UnixMilli() {
				t.Fatal("旧处理者覆盖新排期", score, err)
			}
		})
	}
}

func TestIndexedSaveHealth(t *testing.T) {
	ctx := t.Context()
	unavailable := storage.NewBackendError(storage.BackendRedis, "save", errors.New("offline"))
	for _, dedicated := range []bool{false, true} {
		rt := New(ctx)
		rt.indexed = &indexedRedis{}
		if dedicated {
			rt.indexed.dedicated = &redis.Client{}
		}
		handler := healthAwareDelayHandler{storage: rt}
		handler.ObserveSaveError(unavailable)
		err := rt.requireStorageMode(meta.StorageModeFusion)
		if dedicated && err != nil || !dedicated && !errors.Is(err, ErrStorageUnavailable) {
			t.Fatalf("独立 Save %t，健康门禁 %v", dedicated, err)
		}
		rt.observeStorageError(unavailable)
		if !errors.Is(rt.requireStorageMode(meta.StorageModeFusion), ErrStorageUnavailable) {
			t.Fatal("主库失败被忽略")
		}
	}
}

func TestIndexedRedisSharedHealth(t *testing.T) {
	ctx := t.Context()
	uri := os.Getenv("TX_ST2_REDIS_URI")
	if uri == "" {
		t.Skip("需单机 Redis URI")
	}
	rt := New(ctx)
	cfg := storageconfig.NewRedisConfig(map[string]string{"main": uri, "fusion": uri})
	if err := rt.StartIndexedRedis(ctx, cfg, "tx:st3", ""); err != nil {
		t.Fatal(err)
	}
	if err := rt.CloseRedis(); err != nil {
		t.Fatal(err)
	}
	if err := rt.ProbeBackend(ctx, storage.BackendRedis); err == nil || !errors.Is(rt.requireStorageMode(meta.StorageModeFusion), ErrStorageUnavailable) {
		t.Fatalf("共用端点故障未阻止提交 %v", err)
	}
	if err := rt.StartIndexedRedis(ctx, cfg, "tx:st3", "missing"); err == nil {
		t.Fatal("缺失 Save 配置必须拒启")
	}
	client := &redis.Client{}
	isolated := &indexedRedis{dedicated: client}
	if isolated.deferPing(ctx, client, errors.New("invalid configuration")) || isolated.deferPing(ctx, client, &net.OpError{Err: &net.DNSError{IsNotFound: true}}) {
		t.Fatal("配置错误不能降级")
	}
}
