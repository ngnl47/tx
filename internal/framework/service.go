package framework

import (
	"context"

	"github.com/ngnl47/tx/internal/assembly"
)

// Spec 是可选服务的稳定身份和 runtime 契约。
type Spec struct {
	// Name 是命令行 --services、服务发现和日志共同使用的稳定服务名。
	Name string
	// Plan 由宿主选择实例后解析一次，日志和 Provider 共用。
	Plan *assembly.Plan
	// Direct 只记录当前服务显式取得的能力，连带启动的所有者不在授权范围内。
	Direct []CModID
}

// ResolvedSpec 从实例计划冻结服务的直接授权。宿主不得根据物理资源反推权限。
func ResolvedSpec(plan *assembly.Plan) Spec {
	spec := Spec{Name: plan.ServiceName(), Plan: plan}
	for name := range plan.Direct() {
		spec.Direct = append(spec.Direct, CModID(name))
	}
	return spec
}

// Service 表示一个可独立选择的进程服务。
type Service interface {
	// Spec 返回稳定服务名，选中并完成装配后才使用其直接授权，不得创建资源或启动 goroutine。
	Spec() Spec
	// Init 在依赖能力就绪后装配模块与 Handler，尚不开放业务入口。
	Init(Context) error
}

// Starter 在全部服务初始化、通信入口就绪后执行必备启动工作。
// 返回成功才开放本服务业务入口；控制面可在此加载并等待 Actor Ready。
type Starter interface{ Start(context.Context) error }

// Drainer 让服务停止接受新的外部工作。
type Drainer interface {
	// Drain 停止接收新的外部工作，并在 ctx 截止前完成已接纳工作。
	Drain(context.Context) error
}

// Stopper 释放服务持有的资源。
// Stop 必须幂等，并能清理由失败的 Init/Start 留下的部分资源。
// 尚未完成时返回包含 component.ErrStopDeferred 的错误；其他错误表示已结束但失败。
type Stopper interface {
	// Stop 释放服务持有的资源。
	Stop(context.Context) error
}

// Flusher 在 Actor、后台任务和事务排空后完成服务持久化与业务交接。
// 数据所有者在 ctx 总期限内有限重试未确认写入；Run 不重新执行整轮 Flush。
type Flusher interface{ Flush(context.Context) error }
