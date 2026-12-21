package framework

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/assembly"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/storage"
)

// 只解析装配关系。动态操作复用真实 Provider，不依赖存储后端可用性。
func plannedAccessCatalog(t *testing.T) assembly.Catalog {
	t.Helper()
	factory := func(cmod.Unit) (*graphModule, error) { panic("生成授权时不能构造模组") }
	catalog, err := assembly.NewCatalog([]cmod.Registration{
		cmod.Define(cmod.Spec{Name: "redis-storage"}, factory),
		cmod.Define(cmod.Spec{Name: "mongo-storage"}, factory),
		cmod.Define(cmod.Spec{Name: "fusion-storage", Requires: []cmod.Requirement{cmod.Require("redis-storage"), cmod.Require("mongo-storage")}}, factory),
		cmod.Define(cmod.Spec{Name: "procedure", Requires: []cmod.Requirement{cmod.Require("fusion-storage")}}, factory),
	})
	if err != nil {
		t.Fatal(err)
	}
	return catalog
}

func TestPlannedRuntimeAccessRequiresDirectGrant(t *testing.T) {
	plan, err := plannedAccessCatalog(t).Resolve(assembly.ServiceSpec{
		Name: "game", Requires: []cmod.Requirement{cmod.Require("procedure")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := &runtime{
		selectedCMods: newCModSelection(CModProcedure, CModFusionStorage, CModRedisStorage, CModMongoStorage).ids,
	}
	scope := fixtureInstance(r)
	scope.transaction = txn.NewRuntime()
	scope.storage = newStorageRuntime(t.Context())
	p := scope.access(ResolvedSpec(plan))
	r.serviceAccess = map[string]*runtimeAccess{"game": p}
	service := &serviceContext{service: "game", runtime: r, scope: scope}
	if service.StorageFor(meta.StorageModeFusion) != nil || !service.HasCMod(CModProcedure) {
		t.Fatal("视图与服务直接授权不一致")
	}
	ctx := txruntime.Bind(t.Context(), service.RuntimeAccess())
	if err := txruntime.Procedure(ctx).Call(ctx, lifecycleProcedure(func(*txn.Tx) error { return nil })); err != nil {
		t.Fatal(err)
	}
	// 提交时才知道目标模式，借到写入器不能绕过直接授权。
	writer := txruntime.Writer(ctx)
	spec := meta.TypeSpec{Storage: meta.StorageSpec{Mode: meta.StorageModeFusion}}
	requireAccessRejected(t, `service "game" requires declared CMod "fusion-storage"`, func() { txruntime.FusionReader(ctx) })
	requireAccessRejected(t, string(CModFusionStorage), func() {
		writer.ApplyChangesWithOptions(ctx, spec, storage.RecordKey{}, nil, nil, nil, storage.ApplyOptions{})
	})
	requireAccessRejected(t, string(CModRedisStorage), func() { txruntime.RedisClients(ctx) })
	requireAccessRejected(t, string(CModMongoStorage), func() { txruntime.MongoBackfiller(ctx) })
}

func TestPlannedRuntimeAccessIsolatesInstances(t *testing.T) {
	catalog := plannedAccessCatalog(t)
	for _, tc := range []struct {
		name        string
		mode, other meta.StorageMode
	}{
		{"fusion-storage", meta.StorageModeFusion, meta.StorageModeMongo},
		{"mongo-storage", meta.StorageModeMongo, meta.StorageModeFusion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// 同名服务可有不同直接依赖。进程选择集合为空时，授权仍以实例自己的计划为准。
			plan, err := catalog.Resolve(assembly.ServiceSpec{Name: "game", Requires: []cmod.Requirement{cmod.Require(tc.name)}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			r := &instanceRuntime{runtime: &runtime{}, storage: newStorageRuntime(t.Context())}
			p := r.access(ResolvedSpec(plan))
			reader := p.Reader(tc.mode)
			if reader == nil {
				t.Fatal("已授权读取器不可用")
			}
			requireAccessRejected(t, string(storageCMod(tc.other)), func() { p.Reader(tc.other) })
			requireAccessRejected(t, string(CModProcedure), func() { p.Procedure() })
			r.accessClosed.Store(true)
			requireAccessRejected(t, "closed", func() { p.RequireStorage(tc.mode) })
			requireAccessRejected(t, "closed", func() { reader.LoadDocument(t.Context(), meta.TypeSpec{}, storage.RecordKey{}) })
		})
	}
}

type plannedFusion struct{ runtime *instanceRuntime }

func (*plannedFusion) Start(cmod.Context) error { return nil }
func (f *plannedFusion) Reader() storage.DocumentLoader {
	return modeStorageAccess{runtime: f.runtime, mode: meta.StorageModeFusion}.Reader()
}

type plannedBorrower struct {
	CMods struct{ Fusion storage.DocumentLoader }
}

func (b *plannedBorrower) Init(context.Context) error {
	if b.CMods.Fusion == nil {
		return errors.New("未注入 Fusion 读取视图")
	}
	return nil
}
func (b *plannedBorrower) Start(ctx cmod.Context) error { return b.Init(ctx) }

// 同一张图同时约束服务静态字段和按模式读写的 Provider。Procedure 的依赖始终保留。
func TestPlannedStaticAndDynamicGrant(t *testing.T) {
	r := &instanceRuntime{runtime: &runtime{}, storage: newStorageRuntime(t.Context())}
	catalog, err := assembly.NewCatalog([]cmod.Registration{
		cmod.Define(cmod.Spec{Name: "fusion-storage"}, func(cmod.Unit) (*plannedFusion, error) { return &plannedFusion{r}, nil },
			cmod.Export("Fusion", (*plannedFusion).Reader)),
		cmod.Define(cmod.Spec{Name: "procedure", Requires: []cmod.Requirement{cmod.Require("fusion-storage")}},
			func(cmod.Unit) (*plannedBorrower, error) { return &plannedBorrower{}, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, enabled := range []bool{false, true} {
		plan, err := catalog.Resolve(assembly.ServiceSpec{Name: "game", Requires: []cmod.Requirement{
			cmod.Require("procedure"), cmod.When(enabled, cmod.Require("fusion-storage")),
		}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		service := new(plannedBorrower)
		prepared, err := new(assembly.Batch).Prepare(t.Context(), assembly.Instance{Plan: plan, Service: service})
		access := r.access(ResolvedSpec(plan))
		ctx := txruntime.Bind(t.Context(), access)
		if !enabled {
			if err == nil || !strings.Contains(err.Error(), "CMods.Fusion") || prepared != nil {
				t.Fatalf("间接依赖错误授予服务 %v", err)
			}
			requireAccessRejected(t, "fusion-storage", func() { txruntime.FusionReader(ctx) })
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var entries []component.Registration
		for _, m := range prepared.Modules {
			entries = append(entries, component.Registration{ID: component.ID(m.Name), Owner: m})
		}
		host := component.NewHost(nil, entries, time.Second)
		if err := host.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := prepared.Init(ctx); err != nil {
			t.Fatal(err)
		}
		dynamic := txruntime.FusionReader(ctx)
		if dynamic == nil || service.CMods.Fusion == nil {
			t.Fatal("静态与动态读取授权不一致")
		}
		if err := host.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		r.accessClosed.Store(true)
		for _, reader := range []storage.DocumentLoader{service.CMods.Fusion, dynamic} {
			requireAccessRejected(t, "closed", func() { reader.LoadDocument(ctx, meta.TypeSpec{}, storage.RecordKey{}) })
		}
	}
}
