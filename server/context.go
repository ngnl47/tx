package server

import (
	"context"
	"fmt"
	"strings"

	framework "github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	txstorage "github.com/ngnl47/tx/storage"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	mongodriver "go.mongodb.org/mongo-driver/mongo"
)

// Storage 是 Server 管理的持久化能力，不暴露连接和关闭所有权。
type Storage interface {
	// Context 返回由进程根生命周期派生的只读上下文。
	Context() context.Context
	// ChangeWriter 返回当前能力范围内的变更写入器。
	ChangeWriter() txstorage.ChangeApplier
}

// RedisStorage 只暴露 Redis 文档读写与具名命令接口。
type RedisStorage interface {
	Storage
	// RedisReader 返回带健康闸门的 Redis 文档读取器。
	RedisReader() txstorage.DocumentLoader
	// Clients 返回按存储名称选择的 go-redis 命令接口，不转移 client 所有权。
	Clients() txgoredis.ClientProvider
}

// MongoStorage 提供 MongoDB 文档读写与复用连接的原生数据库入口。
type MongoStorage interface {
	txmongo.DatabaseProvider
	txstorage.VersionedDocumentReplacer
	txmongo.DocumentFinder
	Storage
	// MongoReader 返回带健康闸门的 MongoDB 文档读取器。
	MongoReader() txstorage.DocumentLoader
	txstorage.DocumentBackfiller
	txmongo.CounterStore
}

// FusionStorage 只暴露 Fusion 文档读写。
type FusionStorage interface {
	Storage
	// FusionReader 返回同时依赖 Redis 和 MongoDB 的 Fusion 读取器。
	FusionReader() txstorage.DocumentLoader
}

// Context 供 Service 和 Setup 在装配时借用运行时能力。项目 CMod 通过自己的 CMods 字段借用直接依赖。
// 未声明或不可用的能力在 Service 和 Setup 回调边界转为启动错误，普通业务 panic 继续传播。
type Context interface {
	// 只允许访问服务直接声明的能力。Setup 没有实例资源的借用权。
	CModOneWay() *cluster.OneWay
	CModLocator() *cluster.Locations
	CModActorRuntime() *actor.Runtime
	CModEntityHost() *EntityHost
	// Runtime 返回可在启动装配中绑定的能力；Setup 不授予实例资源，服务仅可借用本实例直接选用的能力。
	Runtime() txruntime.Provider
	// AppID 返回当前应用的稳定集群标识。
	AppID() string
	// Instance 返回本服务的身份和本地生命周期状态。通信声明来自有效目录，进程上下文只返回进程身份。
	Instance() discovery.Instance
	// Tasks 返回当前 owner 的后台任务入口。
	Tasks() lifecycle.Tasks
	// ReportFatal 报告不可恢复的服务错误，关闭决策仍由框架负责。
	ReportFatal(error)
	// Admission 返回进程外部工作准入状态。
	Admission() lifecycle.Admission
	// Storage 返回当前 owner 已声明的最强文档存储能力。
	Storage() Storage
	// CModRedisStorage 返回已声明的 Redis 文档和具名命令接口。
	CModRedisStorage() RedisStorage
	// CModMongoStorage 返回已声明的 MongoDB 文档能力。
	CModMongoStorage() MongoStorage
	// CModFusionStorage 返回已声明的 Fusion 文档能力。
	CModFusionStorage() FusionStorage
	// CModRPC 返回本服务实例的业务方法登记入口。
	CModRPC() txrpc.Registrar
	// CModRPCClient 返回本服务实例借用的定向调用能力。
	CModRPCClient() txrpc.Client
	// CModDiscovery 返回 Watch 维护的只读服务实例目录。
	CModDiscovery() discovery.Directory
	// CModSessionID 返回已声明的 SessionID 分配能力。
	CModSessionID() SessionIDAllocator

	// CModProcedure 返回 Server 管理的单机 Procedure 执行器。
	CModProcedure() txn.Executor
}

// InstanceDirectory 同时提供实例查询和实体承载资格查询，无登记和撤销权限。
type InstanceDirectory = framework.InstanceDirectory

type contextView struct {
	instance *serviceAdapter
	kernel   framework.Context
	owner    string
	setup    bool
}

func newSetupContext(kernel framework.Context) *contextView {
	return &contextView{kernel: kernel, owner: "setup", setup: true}
}

func (view *contextView) AppID() string {
	if view == nil || view.kernel == nil {
		return ""
	}
	return view.kernel.AppID()
}

func (view *contextView) Instance() discovery.Instance {
	if view == nil || view.kernel == nil {
		return discovery.Instance{}
	}
	return view.kernel.Instance()
}

func (view *contextView) Tasks() lifecycle.Tasks {
	if view == nil || view.kernel == nil {
		return nil
	}
	return view.kernel.Tasks()
}

func (view *contextView) Admission() lifecycle.Admission {
	if view == nil || view.kernel == nil {
		return nil
	}
	return view.kernel.Admission()
}

// Storage 返回当前 owner 已声明的最强存储能力，优先级为 Fusion、MongoDB、Redis。
func (view *contextView) Storage() Storage {
	if view != nil && view.kernel != nil {
		if value := view.kernel.Storage(); value != nil {
			return value
		}
		for _, mode := range []meta.StorageMode{meta.StorageModeFusion, meta.StorageModeMongo, meta.StorageModeRedis} {
			if value := view.kernel.StorageFor(mode); value != nil {
				return modeStorageView{storage: value}
			}
		}
	}
	panic(framework.CapabilityError{Err: fmt.Errorf("server: %s has no declared storage CMod", view.ownerName())})
}

func (view *contextView) CModRedisStorage() RedisStorage {
	storage := view.modeStorage(CModRedisStorage, meta.StorageModeRedis)
	advanced := view.kernel.Advanced()
	if advanced == nil || advanced.Redis() == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModRedisStorage)})
	}
	return redisStorageView{modeStorageView: modeStorageView{storage: storage}, clients: advanced.Redis()}
}

type redisStorageView struct {
	modeStorageView
	clients txgoredis.ClientProvider
}

func (view redisStorageView) RedisReader() txstorage.DocumentLoader { return view.storage.Reader() }

func (view redisStorageView) Clients() txgoredis.ClientProvider {
	return view.clients
}

func (view *contextView) CModMongoStorage() MongoStorage {
	storage := view.modeStorage(CModMongoStorage, meta.StorageModeMongo)
	return mongoStorageView{modeStorageView{storage: storage}}
}

func (view *contextView) CModFusionStorage() FusionStorage {
	storage := view.modeStorage(CModFusionStorage, meta.StorageModeFusion)
	return fusionStorageView{modeStorageView{storage: storage}}
}

func (view *contextView) CModRPC() txrpc.Registrar {
	view.require(CModRPC)
	value := view.kernel.RPC()
	if value == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModRPC)})
	}
	return value
}

func (view *contextView) CModRPCClient() txrpc.Client {
	view.require(CModRPCClient)
	value := view.kernel.RPCClient()
	if value == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModRPCClient)})
	}
	return value
}

func (view *contextView) CModDiscovery() discovery.Directory {
	return view.directory()
}

func (view *contextView) directory() framework.InstanceDirectory {
	view.require(CModDiscovery)
	value := view.kernel.Directory()
	if value == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModDiscovery)})
	}
	return value
}

func (view *contextView) CModSessionID() SessionIDAllocator {
	view.require(CModSessionID)
	value := view.kernel.SessionIDs()
	if value == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModSessionID)})
	}
	return value
}

// CModProcedure 返回 Server 管理的单机 Procedure 执行器。
func (view *contextView) CModProcedure() txn.Executor {
	view.require(CModProcedure)
	value := view.kernel.Transaction()
	if value == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModProcedure)})
	}
	return value
}

func (view *contextView) modeStorage(id CModID, mode meta.StorageMode) framework.ModeStorage {
	view.require(id)
	value := view.kernel.StorageFor(mode)
	if value == nil {
		panic(framework.CapabilityError{Err: view.unavailable(id)})
	}
	return value
}

type modeStorageView struct{ storage framework.ModeStorage }

func (view modeStorageView) Context() context.Context { return view.storage.Context() }

func (view modeStorageView) ChangeWriter() txstorage.ChangeApplier {
	return view.storage.ChangeWriter()
}

type mongoStorageView struct{ modeStorageView }

func (view mongoStorageView) MongoDatabase(ctx context.Context, route string, key any) (*mongodriver.Database, error) {
	return view.storage.MongoDatabase(ctx, route, key)
}

func (view mongoStorageView) FindDocument(ctx context.Context, spec meta.TypeSpec, shardKey any, filter txmongo.Filter, fields ...string) (map[string]any, bool, error) {
	return view.storage.FindDocument(ctx, spec, shardKey, filter, fields...)
}

func (view mongoStorageView) MongoReader() txstorage.DocumentLoader { return view.storage.Reader() }

func (view mongoStorageView) BackfillDocumentWithOptions(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, doc map[string]any, options txstorage.ApplyOptions) (bool, error) {
	return view.storage.BackfillDocumentWithOptions(ctx, spec, key, doc, options)
}

func (view mongoStorageView) Reserve(ctx context.Context, routeType string, shardKey any, collection, key string, size int64) (int64, error) {
	return view.storage.Reserve(ctx, routeType, shardKey, collection, key, size)
}

type fusionStorageView struct{ modeStorageView }

func (view fusionStorageView) FusionReader() txstorage.DocumentLoader { return view.storage.Reader() }

func (view *contextView) require(id CModID) {
	if view == nil || view.kernel == nil {
		panic(framework.CapabilityError{Err: fmt.Errorf("server: %s context is unavailable", view.ownerName())})
	}
	if view.kernel.HasCMod(toFrameworkCModID(id)) {
		return
	}
	if view.setup {
		panic(framework.CapabilityError{Err: view.unavailable(id)})
	}
	panic(framework.CapabilityError{Err: fmt.Errorf("server: %s requested CMod %q which is undeclared or unavailable", view.ownerName(), id)})
}

func (view *contextView) unavailable(id CModID) error {
	return fmt.Errorf("server: %s CMod %q is unavailable", view.ownerName(), id)
}

func (view *contextView) ownerName() string {
	if view == nil || strings.TrimSpace(view.owner) == "" {
		return "unknown owner"
	}
	return view.owner
}

// ReadDocumentVersion 取得 Mongo 条件更新的基线版本。
func (view mongoStorageView) ReadDocumentVersion(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey) (txstorage.DocumentVersion, error) {
	return view.storage.ReadDocumentVersion(ctx, spec, key)
}

// ReplaceDocumentAtVersion 只在基线未改变时替换 Mongo 文档。
func (view mongoStorageView) ReplaceDocumentAtVersion(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, doc map[string]any, version txstorage.DocumentVersion) error {
	return view.storage.ReplaceDocumentAtVersion(ctx, spec, key, doc, version)
}

// Runtime 将当前装配边界绑定为稳定能力入口，资源所有权仍归对应宿主。
func (view *contextView) Runtime() txruntime.Provider {
	if view == nil || view.kernel == nil {
		panic(framework.CapabilityError{Err: fmt.Errorf("runtime binding is unavailable without a kernel")})
	}
	return view.kernel.RuntimeAccess()
}

func (view *contextView) ReportFatal(err error) {
	if view != nil && view.kernel != nil {
		view.kernel.ReportFatal(err)
	}
}

func (v *contextView) CModOneWay() *cluster.OneWay {
	v.require(CModOneWay)
	if v.instance == nil || v.instance.oneway.owner == nil {
		panic(framework.CapabilityError{Err: v.unavailable(CModOneWay)})
	}
	return v.instance.oneway.owner.OneWay
}

func (v *contextView) CModLocator() *cluster.Locations {
	v.require(CModLocator)
	if v.instance == nil || v.instance.locator.owner == nil {
		panic(framework.CapabilityError{Err: v.unavailable(CModLocator)})
	}
	return v.instance.locator.owner.Locations
}

func (v *contextView) CModActorRuntime() *actor.Runtime {
	v.require(CModActorRuntime)
	if v.instance == nil || v.instance.actors.engine == nil {
		panic(framework.CapabilityError{Err: v.unavailable(CModActorRuntime)})
	}
	return v.instance.actors.engine.View()
}

func (v *contextView) CModEntityHost() *EntityHost {
	v.require(CModEntityHost)
	if v.instance == nil || v.instance.host.bindings == nil {
		panic(framework.CapabilityError{Err: v.unavailable(CModEntityHost)})
	}
	return v.instance.host.bindings
}
