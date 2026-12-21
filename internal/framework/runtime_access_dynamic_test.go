package framework

import (
	"strings"
	"testing"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/storage"
)

func requireAccessRejected(t *testing.T, reason string, call func()) {
	t.Helper()
	defer func() {
		failure := recover()
		if err, ok := failure.(CapabilityError); !ok || !strings.Contains(err.Error(), reason) {
			t.Errorf("应拒绝访问并提示 %q，实际为 %v", reason, failure)
		}
	}()
	call()
}

func TestRuntimeBorrowedAccessAfterClose(t *testing.T) {
	r := &runtime{
		selectedCMods: map[CModID]struct{}{CModProcedure: {}, CModRedisStorage: {}, CModMongoStorage: {}}}
	scope := fixtureInstance(r)
	scope.storage = newStorageRuntime(t.Context())
	scope.transaction = txn.NewRuntime()
	p := scope.access(Spec{Name: "game", Direct: []CModID{CModProcedure, CModRedisStorage, CModMongoStorage}})
	ctx := t.Context()
	spec := meta.TypeSpec{Storage: meta.StorageSpec{Mode: meta.StorageModeMongo}}
	key := storage.RecordKey{ID: int64(7)}
	reader, writer := p.Reader(meta.StorageModeMongo), p.Writer()
	batch := reader.(storage.BatchDocumentLoader)
	backfiller, clients := p.MongoBackfiller(), p.RedisClients()
	executor := p.Procedure()
	procedure := lifecycleProcedure(func(*txn.Tx) error { return nil })
	r.serviceAccess = map[string]*runtimeAccess{"game": p}
	service := &serviceContext{runtime: r, scope: p.scope, service: "game"}
	scopedWriter := service.StorageFor(meta.StorageModeMongo).ChangeWriter()
	r.accessClosed.Store(true)
	if service.HasCMod(CModMongoStorage) {
		t.Fatal("关闭后仍能借用能力")
	}
	checks := map[string]func(){
		"binding":    func() { service.RuntimeAccess() },
		"modeWriter": func() { scopedWriter.ApplyChangesWithOptions(ctx, spec, key, nil, nil, nil, storage.ApplyOptions{}) },
		"reader":     func() { reader.LoadDocument(ctx, spec, key) },
		"batch":      func() { batch.LoadDocuments(ctx, spec, []storage.RecordKey{key}) },
		"writer":     func() { p.Writer() },
		"write":      func() { writer.ApplyChangesWithOptions(ctx, spec, key, nil, nil, nil, storage.ApplyOptions{}) },
		"delete":     func() { writer.(storage.DeleteApplier).ApplyDelete(ctx, spec, key) },
		"backfill": func() {
			writer.(storage.DocumentBackfiller).BackfillDocumentWithOptions(ctx, spec, key, nil, storage.ApplyOptions{})
		},
		"mongo": func() { backfiller.BackfillDocumentWithOptions(ctx, spec, key, nil, storage.ApplyOptions{}) },
		"redis": func() { clients.Client("main") },
		"call":  func() { executor.Call(ctx, procedure) },
		"submit": func() {
			if f, err := executor.Submit(ctx, procedure); err == nil {
				f.Await(ctx)
			}
		},
	}
	for name, call := range checks {
		t.Run(name, func(t *testing.T) { requireAccessRejected(t, "closed", call) })
	}
}

func TestRuntimeAccessCannotBorrowAnotherService(t *testing.T) {
	r := &runtime{selectedCMods: map[CModID]struct{}{CModMongoStorage: {}, CModRedisStorage: {}, CModFusionStorage: {}}}
	direct := []CModID{CModMongoStorage}
	r.serviceAccess = map[string]*runtimeAccess{
		"login": (&instanceRuntime{runtime: r, storage: newStorageRuntime(t.Context())}).access(Spec{Name: "login", Direct: direct}),
		"game":  (&instanceRuntime{runtime: r, storage: newStorageRuntime(t.Context())}).access(Spec{Name: "game", Direct: []CModID{CModFusionStorage}}),
	}
	direct[0] = CModFusionStorage // 修改构造输入不得更改已冻结的授权。
	login := &serviceContext{runtime: r, scope: r.serviceAccess["login"].scope, service: "login"}
	if !login.HasCMod(CModMongoStorage) || login.HasCMod(CModFusionStorage) || login.HasCMod(CModRedisStorage) {
		t.Error("服务可见范围与直接授权不符")
	}
	if login.Storage() != nil || login.StorageFor(meta.StorageModeFusion) != nil {
		t.Fatal("向服务暴露了进程或其他服务的存储")
	}
	unknown := &serviceContext{runtime: r, service: "missing"}
	if unknown.HasCMod(CModMongoStorage) {
		t.Fatal("未登记的服务可见其他服务能力")
	}
	requireAccessRejected(t, "missing", func() { unknown.RuntimeAccess() })
	p := login.RuntimeAccess()
	if p != r.serviceAccess["login"] {
		t.Fatal("服务未复用启动时冻结的直接授权")
	}
	ctx := t.Context()
	spec := meta.TypeSpec{Storage: meta.StorageSpec{Mode: meta.StorageModeFusion}}
	key := storage.RecordKey{ID: int64(7)}
	// 建角读取与缺失回填显式选择 Mongo。这里没有启动后端，应抵达 Mongo 并收到未配置错误。
	_, _, readErr := p.Reader(meta.StorageModeMongo).LoadDocument(ctx, spec, key)
	_, backfillErr := p.MongoBackfiller().BackfillDocumentWithOptions(ctx, spec, key, nil, storage.ApplyOptions{})
	for _, err := range []error{readErr, backfillErr} {
		if err == nil || !strings.Contains(err.Error(), "mongo") {
			t.Fatalf("显式 Mongo 路由不符，实际为 %v", err)
		}
	}
	game := (&serviceContext{runtime: r, scope: r.serviceAccess["game"].scope, service: "game"}).RuntimeAccess()
	game.RequireStorage(meta.StorageModeFusion)
	requireAccessRejected(t, string(CModMongoStorage), func() { game.MongoBackfiller() })
	requireAccessRejected(t, string(CModRedisStorage), func() { game.RedisClients() })
	requireAccessRejected(t, "unknown", func() { game.RequireStorage("unknown") })
	writer := p.Writer()
	checks := map[string]func(){
		"read":   func() { p.Reader(meta.StorageModeFusion) },
		"write":  func() { writer.ApplyChangesWithOptions(ctx, spec, key, nil, nil, nil, storage.ApplyOptions{}) },
		"delete": func() { writer.(storage.DeleteApplier).ApplyDelete(ctx, spec, key) },
		"backfill": func() {
			writer.(storage.DocumentBackfiller).BackfillDocumentWithOptions(ctx, spec, key, nil, storage.ApplyOptions{})
		},
	}
	for name, call := range checks {
		t.Run(name, func(t *testing.T) { requireAccessRejected(t, string(CModFusionStorage), call) })
	}
}
