package server

import (
	"context"
	"errors"

	framework "github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/lifecycle"
)

// Server 持有进程的能力与服务生命周期。
type Server struct {
	kernel *framework.Server
}

// Start 装配能力并启动选中的服务；ctx 约束启动钩子，后台任务由宿主另行管理。
// 返回成功表示选中服务启动、业务准入与可靠任务消费接线完成，不表示所有 Actor 已加载。
// 启动失败会回滚已取得资源；清理尚未完成时保留依赖，调用方应继续调用 Stop 收尾。
func (server *Server) Start(ctx context.Context, options RunOptions) error {
	if server == nil || server.kernel == nil {
		return errors.New("server: server is nil")
	}
	return server.kernel.Start(ctx, options.toFramework())
}

// Run 启动服务，等待 ctx 取消或框架致命错误，按依赖顺序关闭进程资源。
// 入口不重试整轮关闭；持有待写数据的组件在统一总期限内有限重试。
// 等待超时不代表原工作已退出。Run 等待本轮关闭真正返回，最终失败由进程入口非零退出。
func (server *Server) Run(ctx context.Context, options RunOptions) error {
	if server == nil || server.kernel == nil {
		return errors.New("server: server is nil")
	}
	return server.kernel.Run(ctx, options.toFramework())
}

// Drain 关闭服务外部准入，排空已领取的可靠任务，再关闭 Actor 准入并等待已接纳工作完成。
// 等待在途响应、事务、最终写回及业务身份交接。成功时仍保留控制口与物理释放所需资源。
// 与控制口、Run、Stop 共用业务排水和交接。加入已有排水时，ctx 只限制本次等待。
// 启动过程中返回 lifecycle.ErrNotReady，启动成功后可重新发起。完整关闭使用 Stop。
func (server *Server) Drain(ctx context.Context) error {
	if server == nil || server.kernel == nil {
		return errors.New("server: server is nil")
	}
	return server.kernel.Drain(ctx)
}

// Stop 发起或接续业务交接，随后释放服务、控制口、根任务和模组资源。
// 常规排水、写回或任务退出尚未完成时保留所需资源并返回错误，允许再次调用。
// 发起关闭时各阶段共用调用方期限与 DrainTimeout 中较早的期限。
// 接续正在执行的业务排水时沿用剩余预算，加入已有完整关闭只等待该轮结果。
// ctx 取消不证明后台工作已经退出；进程关闭编排使用 Run。
func (server *Server) Stop(ctx context.Context) error {
	if server == nil || server.kernel == nil {
		return errors.New("server: server is nil")
	}
	return server.kernel.Stop(ctx)
}

// ServiceStatus 查询选中服务的阶段；停止后仍保留失败信息。
func (server *Server) ServiceStatus(name string) (lifecycle.ServiceStatus, bool) {
	if server == nil || server.kernel == nil {
		return lifecycle.ServiceStatus{}, false
	}
	return server.kernel.ServiceStatus(name)
}
