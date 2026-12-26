package framework

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"

	"github.com/ngnl47/tx/modules/actor/location"
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/sessionid"
	txstorage "github.com/ngnl47/tx/storage"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
)

// StorageReaders 汇集各存储模式带健康闸门的读取能力。
type StorageReaders interface {
	// RedisReader 返回带健康闸门的 Redis 文档读取器；未装配时返回 nil。
	RedisReader() txstorage.DocumentLoader
	// MongoReader 返回带健康闸门的 Mongo 文档读取器；未装配时返回 nil。
	MongoReader() txstorage.DocumentLoader
	// FusionReader 返回同时依赖 Redis 与 Mongo 的 Fusion 读取器；未装配时返回 nil。
	FusionReader() txstorage.DocumentLoader
}

// Storage 是稳定的应用侧存储契约。连接池、健康状态、后台任务和关闭流程仍由 server 管理。
type Storage interface {
	StorageReaders
	// Context 返回由进程根生命周期派生的只读上下文。
	Context() context.Context
	// ChangeWriter 返回按 TypeSpec 存储模式分发的变更写入器。
	ChangeWriter() txstorage.ChangeApplier
}

// ModeStorage 是绑定到单一持久化模式的窄能力视图。
// 读取固定走已授权的后端，通用变更写入另需核对类型的存储模式。
type ModeStorage interface {
	txmongo.DatabaseProvider
	txstorage.VersionedDocumentReplacer
	txmongo.DocumentFinder
	// Context 返回由进程根生命周期派生的只读上下文。
	Context() context.Context
	// Reader 返回当前模式唯一的文档读取器。
	Reader() txstorage.DocumentLoader
	// ChangeWriter 返回只接受当前模式 TypeSpec 的变更写入器。
	ChangeWriter() txstorage.ChangeApplier
	// BackfillDocumentWithOptions 只允许 Mongo 模式执行仅缺失时写入。
	BackfillDocumentWithOptions(context.Context, meta.TypeSpec, txstorage.RecordKey, map[string]any, txstorage.ApplyOptions) (bool, error)
	// Reserve 只允许 Mongo 模式按路由分片预留调用方指定的计数区间。
	Reserve(context.Context, string, any, string, string, int64) (int64, error)
}

// Advanced 暴露第一版受支持的专家级扩展面。普通业务服务应直接使用 Context 的能力方法。
type Advanced interface {
	// Redis 返回 Redis 具名命令接口；普通 GD 读写不应使用该入口。
	Redis() txgoredis.ClientProvider
}

// InstanceDirectory 将同一只读目录按服务查询和实体定位两种能力交付，借用者只声明所需接口。
type InstanceDirectory interface {
	discovery.Directory
	location.Discovery
}

// Context 是传递给选中服务的稳定能力视图，并隔离资源所有权。
// 它可以执行业务工作，但返回的模块契约均不包含进程启动或停止权限。
type Context interface {
	// RuntimeAccess 返回启动装配时为当前服务冻结的直接授权视图。
	RuntimeAccess() txruntime.Provider
	// AppID 返回当前应用的稳定集群标识。
	AppID() string
	// Instance 在服务内返回本服务实例，进程上下文只返回进程身份。
	Instance() discovery.Instance
	// Tasks 返回当前 owner 独立的后台任务入口；框架会在释放 owner 前取消并等待这些任务。
	Tasks() lifecycle.Tasks
	// ReportFatal 将不可恢复的服务错误交给 Server 统一终止流程。
	ReportFatal(error)
	// Admission 返回当前进程的外部工作准入状态。
	Admission() lifecycle.Admission
	// Storage 供内置模组取得本实例已装配的存储能力。服务通过 StorageFor 选择直接取得的模式。
	Storage() Storage
	// StorageFor 返回绑定到单一持久化模式的窄存储能力；未装配时返回 nil。
	StorageFor(meta.StorageMode) ModeStorage
	// RPC 返回实例的业务方法登记入口。
	RPC() txrpc.Registrar
	// RPCClient 只借出实例定向调用能力。
	RPCClient() txrpc.Client
	// Directory 返回服务发现维护的只读实例目录；未启用时返回 nil。
	Directory() InstanceDirectory

	// Transaction 返回单机 Procedure 执行器；无状态服务返回 nil。
	Transaction() txn.Executor
	// SessionIDs 返回绑定当前 Discovery 运行身份的 SessionID 分配器；未启用时返回 nil。
	SessionIDs() sessionid.Allocator
	// HasCMod 判断服务是否直接取得能力，宿主按本次启动选择判断。
	HasCMod(CModID) bool
	// Advanced 返回受支持的专家级扩展面。
	Advanced() Advanced
}

type serviceContext struct {
	scope     *instanceRuntime
	service   string
	runtime   *runtime
	admission lifecycle.Admission
	tasks     lifecycle.Tasks
}

type cmodContext struct {
	server *Server
	*serviceContext
	tasks lifecycle.Tasks
}

// 预检没有所有者子任务，不能回退到整个进程的根任务。
func (current *cmodContext) Tasks() lifecycle.Tasks { return current.tasks }

func newServiceContext(runtime *runtime, admission lifecycle.Admission) Context {
	return &serviceContext{runtime: runtime, admission: admission}
}

func newServiceContextWithTasks(runtime *runtime, admission lifecycle.Admission, tasks lifecycle.Tasks) Context {
	return &serviceContext{runtime: runtime, admission: admission, tasks: tasks}
}

func newCModContext(server *Server) *cmodContext {
	if server == nil {
		return &cmodContext{}
	}
	return &cmodContext{
		server: server, serviceContext: &serviceContext{runtime: server.runtime},
	}
}

func (context *cmodContext) BindTransactionCommitParticipant(participant txn.CommitParticipant) error {
	if context == nil || context.scope == nil || context.scope.transaction == nil {
		return errors.New("framework: transaction runtime is not configured")
	}
	if err := context.scope.transaction.BindCommitParticipant(participant); err != nil {
		return err
	}
	context.scope.commitParticipant = participant
	return nil
}

func (service *serviceContext) AppID() string {
	if service == nil || service.runtime == nil {
		return ""
	}
	return service.runtime.config.AppID
}

func (service *serviceContext) Instance() discovery.Instance {
	if service == nil || service.runtime == nil {
		return discovery.Instance{}
	}
	if service.scope != nil {
		return service.scope.snapshot()
	}
	return service.runtime.instanceSnapshot()
}

func (service *serviceContext) Tasks() lifecycle.Tasks {
	if service != nil && service.tasks != nil {
		return service.tasks
	}
	if service == nil || service.runtime == nil || service.runtime.lifecycle == nil {
		return nil
	}
	return taskAccess{Context: service.runtime.lifecycle, root: service.runtime.lifecycle}
}

func (service *serviceContext) Admission() lifecycle.Admission {
	if service == nil {
		return nil
	}
	return service.admission
}

func (service *serviceContext) Storage() Storage {
	if service == nil || service.service != "" || service.runtime == nil || service.runtime.accessClosed.Load() || service.scope == nil || service.scope.storage == nil {
		return nil
	}
	return storageAccess{access: &runtimeAccess{runtime: service.runtime, scope: service.scope, direct: service.scope.selection.cmods.ids}}
}

func (service *serviceContext) StorageFor(mode meta.StorageMode) ModeStorage {
	if service == nil || service.runtime == nil || service.scope == nil || service.scope.storage == nil || !service.HasCMod(storageCMod(mode)) {
		return nil
	}
	return modeStorageAccess{runtime: service.scope, mode: mode}
}

func (service *serviceContext) RPC() txrpc.Registrar {
	if service == nil || service.scope == nil || service.scope.rpc == nil || !service.HasCMod(CModRPC) {
		return nil
	}
	return rpcAccess{service.scope.rpc}
}

func (service *serviceContext) RPCClient() txrpc.Client {
	if service == nil || service.scope == nil || service.scope.rpcClient == nil || !service.HasCMod(CModRPCClient) {
		return nil
	}
	return service.scope.rpcClient.Client()
}

func (service *serviceContext) Directory() InstanceDirectory {
	if service == nil || service.runtime == nil || service.runtime.directory == nil {
		return nil
	}
	return directoryAccess{directory: service.runtime.directory}
}

func (service *serviceContext) Transaction() txn.Executor {
	if service == nil || service.runtime == nil || service.scope == nil || service.scope.transaction == nil {
		return nil
	}
	return transactionAccess{runtime: service.scope}
}

func (service *serviceContext) SessionIDs() sessionid.Allocator {
	if service == nil || service.runtime == nil {
		return nil
	}
	return service.runtime.sessionIDsSnapshot()
}

func (service *serviceContext) HasCMod(id CModID) bool {
	if service == nil || service.runtime == nil || service.runtime.accessClosed.Load() {
		return false
	}
	if service.service == "" {
		if service.scope != nil {
			return service.scope.selection.HasCMod(id)
		}
		return service.runtime.hasCMod(id)
	}
	p := service.runtime.serviceAccess[service.service]
	if p == nil {
		return false
	}
	_, ok := p.direct[id]
	return ok
}

func (service *serviceContext) Advanced() Advanced {
	if service == nil {
		return nil
	}
	return advancedAccess{runtime: service.scope}
}

func (service *serviceContext) ReportFatal(err error) {
	if service != nil && service.runtime != nil && service.runtime.reportFatal != nil {
		service.runtime.reportFatal(err)
	}
}
