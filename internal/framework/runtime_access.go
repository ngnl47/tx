package framework

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/entitycache"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/redis/goredis"
	mongodriver "go.mongodb.org/mongo-driver/mongo"
)

// runtimeAccess 只保存该服务直接取得的能力。存储模式直到生成代码提交操作时才能确定。
type runtimeAccess struct {
	runtime *runtime
	scope   *instanceRuntime
	service string
	direct  map[CModID]struct{}
}

func (r *instanceRuntime) access(spec Spec) *runtimeAccess {
	direct := make(map[CModID]struct{}, len(spec.Direct))
	for _, id := range spec.Direct {
		direct[id] = struct{}{}
	}
	return &runtimeAccess{runtime: r.runtime, scope: r, service: spec.Name, direct: direct}
}

// BindService 仅供实例级入口使用。传输层只持有绑定函数，不解析服务授权。
func (c *cmodContext) BindService(ctx context.Context) context.Context {
	return c.scope.provider.bindIncoming(ctx)
}

// 已在目标实例内时沿用原操作，包括当前事务。跨实例直调不得借用来源的事务和缓存。
func (p *runtimeAccess) bindIncoming(ctx context.Context) context.Context {
	if txruntime.ProviderFrom(ctx) == p {
		return ctx
	}
	if current, _ := txn.FromContext(ctx); current != nil {
		ctx = txn.WithoutTransaction(ctx)
	}
	return txruntime.Bind(entitycache.WithoutAccess(ctx), p)
}

// RuntimeAccess 复用启动时冻结的授权，服务初始化、后台任务和收尾看到同一个视图。
// 进程 Setup 不向任何实例借用存储、缓存与事务。
func (c *serviceContext) RuntimeAccess() txruntime.Provider {
	r := c.runtime
	r.requireOpen()
	if c.service == "" {
		return r.setupAccess()
	}
	p := r.serviceAccess[c.service]
	if p == nil {
		panic(CapabilityError{Err: fmt.Errorf("service %q has no runtime binding", c.service)})
	}
	return p
}

func (r *runtime) setupAccess() *runtimeAccess {
	return &runtimeAccess{runtime: r, service: "setup"}
}

func (r *runtime) requireOpen() {
	if r.accessClosed.Load() {
		panic(CapabilityError{Err: fmt.Errorf("framework: runtime is closed")})
	}
}

func (p *runtimeAccess) requireOpen() { p.runtime.requireOpen() }

func (p *runtimeAccess) AppID() string {
	p.requireOpen()
	return p.runtime.config.AppID
}

func (p *runtimeAccess) require(id CModID) {
	p.requireOpen()
	if _, ok := p.direct[id]; !ok {
		panic(CapabilityError{Err: fmt.Errorf("service %q requires declared CMod %q", p.service, id)})
	}
}

func storageCMod(mode meta.StorageMode) CModID {
	switch mode {
	case meta.StorageModeRedis:
		return CModRedisStorage
	case meta.StorageModeMongo:
		return CModMongoStorage
	case meta.StorageModeFusion:
		return CModFusionStorage
	}
	panic(CapabilityError{Err: fmt.Errorf("unsupported storage mode %q", mode)})
}

func (p *runtimeAccess) RequireStorage(mode meta.StorageMode) {
	p.require(storageCMod(mode))
}

func (p *runtimeAccess) Reader(mode meta.StorageMode) storage.DocumentLoader {
	p.RequireStorage(mode)
	return modeStorageAccess{runtime: p.scope, mode: mode}.Reader()
}

func (p *runtimeAccess) Writer() storage.ChangeApplier {
	p.requireOpen()
	return runtimeWriter{access: p}
}

// 写入、删除和通用回填共用按类型选后端的授权，借出的写入器不携带其他能力。
type runtimeWriter struct{ access *runtimeAccess }

func (w runtimeWriter) ApplyChangesWithOptions(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, source change.Source, resolver change.FieldNameResolver, values change.ValueResolver, options storage.ApplyOptions) error {
	w.access.RequireStorage(spec.Storage.Mode)
	return w.access.scope.storage.ChangeWriter().ApplyChangesWithOptions(ctx, spec, key, source, resolver, values, options)
}

func (w runtimeWriter) ApplyDelete(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) error {
	w.access.RequireStorage(spec.Storage.Mode)
	return w.access.scope.storage.ChangeWriter().(storage.DeleteApplier).ApplyDelete(ctx, spec, key)
}

func (w runtimeWriter) BackfillDocumentWithOptions(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, doc map[string]any, options storage.ApplyOptions) (bool, error) {
	w.access.RequireStorage(spec.Storage.Mode)
	return w.access.scope.storage.ChangeWriter().(storage.DocumentBackfiller).BackfillDocumentWithOptions(ctx, spec, key, doc, options)
}

func (p *runtimeAccess) Procedure() txn.Executor {
	p.require(CModProcedure)
	return transactionAccess{runtime: p.scope}
}

func (p *runtimeAccess) RedisClients() goredis.ClientProvider {
	p.require(CModRedisStorage)
	return advancedAccess{runtime: p.scope}.Redis()
}

// MongoBackfiller 仅访问 Mongo，允许对 Fusion 类型执行建角时的显式缺失回填。
func (p *runtimeAccess) MongoBackfiller() storage.DocumentBackfiller {
	p.require(CModMongoStorage)
	return modeStorageAccess{runtime: p.scope, mode: meta.StorageModeMongo}
}

func (p *runtimeAccess) MongoDatabase(ctx context.Context, route string, key any) (*mongodriver.Database, error) {
	p.require(CModMongoStorage)
	return p.scope.storage.MongoDatabase(ctx, route, key)
}
