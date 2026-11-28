package framework

import (
	"context"
)

// Spec 是可选服务的稳定身份和 runtime 契约。
type Spec struct {
	// Name 是命令行 --services、服务发现和日志共同使用的稳定服务名。
	Name string
	// Requires 声明该 L4 服务需要启用的 L3 能力模组。
	Requires []CModID
}

// Service 表示一个可独立选择的进程服务。
type Service interface {
	// Spec 返回服务的稳定身份和能力依赖，不得创建资源或启动 goroutine。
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

// Flusher 在 Actor 与后台任务排空后完成持久化。
// 数据所有者在 ctx 总期限内有限重试未确认写入；Run 不重新执行整轮 Flush。
type Flusher interface{ Flush(context.Context) error }
