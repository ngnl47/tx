package server

import (
	"context"

	"github.com/ngnl47/tx/internal/framework"
)

// CModID 是 Server 能力模组的稳定身份。
type CModID string

const (
	// CModLocator 持有所属服务的实体定位与退出记录。
	CModLocator CModID = CModID(framework.CModLocator)
	// CModEntityHost 声明实体承载资格和正常退出证明责任，不要求单向接收端点。
	CModEntityHost CModID = CModID(framework.CModEntityHost)
	// CModOneWay 提供实例独占的单向投递能力。只发 Tell 不启动接收端点。
	CModOneWay CModID = CModID(framework.CModOneWay)
	// CModActorRuntime 持有本服务的 Actor 执行能力，无需服务发现、实体定位或通信监听。
	CModActorRuntime CModID = CModID(framework.CModActorRuntime)
	// CModRedisStorage 提供 Redis 文档读写与具名命令接口。
	CModRedisStorage CModID = "redis-storage"
	// CModMongoStorage 提供 MongoDB 文档读写能力。
	CModMongoStorage CModID = "mongo-storage"
	// CModFusionStorage 组合 Redis 热数据、MongoDB 冷数据和延迟回写能力。
	CModFusionStorage CModID = "fusion-storage"
	// CModRPC 提供本服务实例独占的 Unary 登记入口。
	CModRPC CModID = "rpc"
	// CModRPCClient 提供本服务实例的定向 Unary 调用能力。
	CModRPCClient CModID = "rpc-client"
	// CModDiscovery 提供 etcd 注册、发现和实例目录。
	CModDiscovery CModID = "discovery"
	// CModSessionID 提供绑定 Discovery 运行身份的 SessionID 分配能力。
	CModSessionID CModID = "session-id"

	// CModProcedure 组合单机事务、缓存提交参与者与直接写回。
	CModProcedure CModID = "procedure"
)

// SessionIDAllocator 只分配当前集群内有效生命周期的 SessionID。
type SessionIDAllocator interface {
	AllocateSessionID(context.Context) (int64, error)
}

// ComponentSpec 描述 CMod 内部组件拓扑，只用于校验、日志和审计。
type ComponentSpec struct {
	// Role 是组件在父 Builder 中的稳定职责名称，同级不可重复。
	Role string
	// Name 是当前职责选用的具体实现名称。
	Name string
	// Optional 表示组件只在 Services 命中本轮 L4 服务时生效。
	Optional bool
	// Services 列出启用可选组件的 L4 服务名。
	Services []string
	// Components 描述当前组件继续组合的子组件。
	Components []ComponentSpec
}

// CModShutdownReporter 供组件和服务补充已完成关闭操作的错误。
// ShutdownError 只读已完成操作的结果，不等待、不做 I/O、不发起关闭或重试。
// 宿主在本次关闭或启动回滚返回前读取，即使排水失败尚未执行 Stop。
// 实现应保留结果到本次启动结束；尚无错误时返回 nil。
type CModShutdownReporter interface {
	ShutdownError() error
}

func toFrameworkCModID(id CModID) framework.CModID { return framework.CModID(id) }

func toFrameworkCModIDs(ids []CModID) []framework.CModID {
	result := make([]framework.CModID, len(ids))
	for i, id := range ids {
		result[i] = toFrameworkCModID(id)
	}
	return result
}

func toFrameworkComponentSpecs(values []ComponentSpec) []framework.ComponentSpec {
	result := make([]framework.ComponentSpec, len(values))
	for i, value := range values {
		result[i] = framework.ComponentSpec{
			Role:       value.Role,
			Name:       value.Name,
			Optional:   value.Optional,
			Services:   append([]string(nil), value.Services...),
			Components: toFrameworkComponentSpecs(value.Components),
		}
	}
	return result
}
