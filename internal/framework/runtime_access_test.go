package framework

import (
	"context"
	"testing"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/entitycache"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
)

func TestProcedureAccessDoesNotExposeOwner(t *testing.T) {
	r := &runtime{selectedCMods: map[CModID]struct{}{CModProcedure: {}}}
	fixtureInstance(r).transaction = txn.NewRuntime()
	ctx := txruntime.Bind(t.Context(), fixtureInstance(r).access(Spec{Name: "game", Direct: []CModID{CModProcedure}}))
	for _, executor := range []txn.Executor{txruntime.Procedure(ctx), (&serviceContext{runtime: r, scope: fixtureInstance(r)}).Transaction()} {
		if _, ok := executor.(interface{ Drain(context.Context) error }); ok {
			t.Fatal("普通事务执行入口暴露了运行时关闭能力")
		}
		calls := 0
		p := lifecycleProcedure(func(*txn.Tx) error { calls++; return nil })
		if err := executor.Call(ctx, p); err != nil {
			t.Fatal(err)
		}
		future, err := executor.Submit(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		if err := future.Await(ctx); err != nil {
			t.Fatal(err)
		}
		if calls != 2 {
			t.Fatalf("受限视图未执行 Call/Submit: %d", calls)
		}
	}
}

func TestServiceAccessIsolationAndLifetime(t *testing.T) {
	a := &runtime{config: Config{AppID: "app-a"}, selectedCMods: map[CModID]struct{}{CModProcedure: {}}}
	b := &runtime{config: Config{AppID: "app-b"}, selectedCMods: map[CModID]struct{}{CModProcedure: {}}}
	pa := (&instanceRuntime{runtime: a}).access(Spec{Name: "game", Direct: []CModID{CModProcedure}})
	pb := (&instanceRuntime{runtime: b}).access(Spec{Name: "game", Direct: []CModID{CModProcedure}})
	ca := txruntime.Bind(context.Background(), pa)
	cb := txruntime.Bind(context.Background(), pb)
	if txruntime.AppID(ca) != "app-a" || txruntime.AppID(cb) != "app-b" {
		t.Fatal("应用标识未跟随上下文")
	}
	if txruntime.ProviderFrom(ca) == txruntime.ProviderFrom(cb) {
		t.Fatal("应用作用域混用")
	}
	requireAccessRejected(t, string(CModMongoStorage), func() { txruntime.MongoReader(ca) })
	requireAccessRejected(t, string(CModMongoStorage), func() { txruntime.MongoDatabase(ca, "world", 1) })
	a.accessClosed.Store(true)
	requireAccessRejected(t, "closed", func() { txruntime.Procedure(ca) })
	requireAccessRejected(t, "closed", func() { txruntime.AppID(ca) })
	requireAccessRejected(t, "closed", func() { txruntime.MongoDatabase(ca, "world", 1) })
	if txruntime.AppID(cb) != "app-b" {
		t.Fatal("关闭一个实例影响了另一实例的授权")
	}
}

func TestNativeMongoModeIsolation(t *testing.T) {
	access := modeStorageAccess{mode: "redis"}
	if _, err := access.MongoDatabase(t.Context(), "world", 1); err == nil {
		t.Fatal("Redis 能力视图泄露 Mongo 原生入口")
	}
}

func TestServiceTasksKeepAccess(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	p := fixtureInstance(&runtime{}).access(Spec{Name: "test"})
	tasks := taskAccess{Context: txruntime.Bind(root, p), root: root}
	result := make(chan bool, 1)
	if err := tasks.Go(func(ctx context.Context) { result <- txruntime.ProviderFrom(ctx) == p }); err != nil {
		t.Fatal(err)
	}
	if !<-result {
		t.Fatal("后台任务丢失服务作用域")
	}
	root.Cancel()
	root.Wait()
}

func TestServiceShutdownKeepsAccess(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(t.Context())
	r := &runtime{lifecycle: root}
	p := fixtureInstance(r).access(Spec{Name: "game"})
	r.serviceAccess = map[string]*runtimeAccess{"game": p}
	check := func(ctx context.Context) error {
		if txruntime.ProviderFrom(ctx) != p {
			t.Error("生命周期回调丢失服务能力")
		}
		return nil
	}
	registry, err := newRegistry(testService{spec: Spec{Name: "game"}, start: func(c Context) error { return check(c.Tasks()) }, drain: check, stop: check})
	if err != nil {
		t.Fatal(err)
	}
	host := newServiceHost(registry, r)
	if err := host.start([]string{"game"}); err != nil {
		t.Fatal(err)
	}
	if err := host.stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestStartupRuntimeBinding(t *testing.T) {
	r := &runtime{config: Config{AppID: "bound"}, selectedCMods: map[CModID]struct{}{CModProcedure: {}}}
	r.serviceAccess = map[string]*runtimeAccess{
		"game":  fixtureInstance(r).access(Spec{Name: "game", Direct: []CModID{CModProcedure}}),
		"login": (&instanceRuntime{runtime: r}).access(Spec{Name: "login"}),
	}
	r.serviceAccess["game"].scope.transaction = txn.NewRuntime()
	setup := newServiceContext(r, nil).RuntimeAccess()
	declared := (&serviceContext{runtime: r, service: "game"}).RuntimeAccess()
	restricted := (&serviceContext{runtime: r, service: "login"}).RuntimeAccess()
	if setup.AppID() != "bound" || declared.Procedure() == nil {
		t.Fatal("绑定未复用同一进程")
	}
	requireAccessRejected(t, string(CModProcedure), func() { restricted.Procedure() })
	requireAccessRejected(t, string(CModProcedure), func() { setup.Procedure() })
	if _, err := setup.(*runtimeAccess).EntityCache(); err == nil {
		t.Fatal("进程取得了实例缓存")
	}
	requireAccessRejected(t, string(CModMongoStorage), func() { setup.MongoBackfiller() })
	r.accessClosed.Store(true)
	requireAccessRejected(t, "closed", func() { setup.AppID() })
	requireAccessRejected(t, "closed", func() { declared.Procedure() })
}

func TestEntityCacheIsolatedAcrossServicesAndApplications(t *testing.T) {
	newApp := func() *runtime {
		tasks := lifecycle.NewWaitGroupContext(t.Context())
		t.Cleanup(func() { tasks.Cancel(); tasks.Wait() })
		return &runtime{lifecycle: tasks}
	}
	a, b := newApp(), newApp()
	game := (&instanceRuntime{runtime: a}).access(Spec{Name: "game"})
	world := (&instanceRuntime{runtime: a}).access(Spec{Name: "world"})
	other := (&instanceRuntime{runtime: b}).access(Spec{Name: "game"})
	ca, err := game.EntityCache()
	if err != nil {
		t.Fatal(err)
	}
	cw, err := world.EntityCache()
	if err != nil {
		t.Fatal(err)
	}
	cb, err := other.EntityCache()
	if err != nil {
		t.Fatal(err)
	}
	if ca == cw || ca == cb || cw == cb {
		t.Fatal("缓存跨实例共享")
	}
	a.accessClosed.Store(true)
	requireAccessRejected(t, "closed", func() { game.EntityCache() })
}

// 本服务派生操作保留事务。跨服务直调只继承调用链信息，不把提交、缓存使用期交给对方。
func TestLocalCallUsesTargetTransactionBoundary(t *testing.T) {
	source := (&instanceRuntime{runtime: &runtime{}}).access(Spec{Name: "from", Direct: []CModID{CModMongoStorage}})
	target := (&instanceRuntime{runtime: &runtime{}}).access(Spec{Name: "to"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx, end := entitycache.Begin(entitycache.Bind(ctx, new(entitycache.Runtime)))
	defer end()
	var received context.Context
	for _, parent := range []context.Context{txruntime.Bind(ctx, source), ctx} {
		err := txn.NewRuntime().Call(parent, lifecycleProcedure(func(tx *txn.Tx) error {
			if txruntime.ProviderFrom(parent) == source {
				same := source.bindIncoming(tx.Context())
				if got, ok := txn.FromContext(same); !ok || got != tx || entitycache.FromContext(same) == nil {
					t.Fatal("实例内派生上下文丢失事务或缓存")
				}
			}
			received = target.bindIncoming(tx.Context())
			if got, _ := txn.FromContext(received); got != nil || entitycache.FromContext(received) != nil || txruntime.ProviderFrom(received) != target {
				t.Error("目标取得来源的事务或缓存")
			} else {
				cache := new(entitycache.Cache[int, int])
				if _, _, err := cache.Find(received, 1); err != entitycache.ErrScopeRequired {
					t.Errorf("目标复用来源使用期 %v", err)
				}
			}
			requireAccessRejected(t, string(CModMongoStorage), func() { txruntime.MongoReader(received) })
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	if received.Err() != context.Canceled {
		t.Fatal("切换授权丢失取消信号")
	}
}
