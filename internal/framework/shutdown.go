package framework

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
)

var errStopDeferred = errors.New("framework: shutdown deferred; resources retained for retry")

// Drain 先关闭服务和 Actor 准入，再摘除普通路由并等待已接受的工作完成。
// 等待本进程服务任务和完整 Node.Close，不完成最终事务排水、写回或关闭 RPC。
func (server *Server) Drain(ctx context.Context) error {
	if server == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	server.mu.Lock()
	// Control 可能已监听。启动中的空操作若返回成功，协调器会永久复用已排空状态。
	if server.starting {
		server.mu.Unlock()
		return lifecycle.ErrNotReady
	}
	if !server.started || server.finalizing {
		server.mu.Unlock()
		return nil
	}
	runtime := server.runtime
	discoveryRuntime := server.discovery
	host := server.host
	cmods := server.cmodHost
	server.mu.Unlock()
	host.beginDrain()
	var managementErr error
	if runtime != nil {
		// 发号可能等待外部 I/O，先取消才能让已接纳的 Login 请求退出。
		// 仅关闭新 Session 发号，不取消其他已接纳业务的执行上下文。
		runtime.closeSessionIDs()
		managementErr = runtime.stopEntityCacheManagement(ctx, false)
	}
	if err := server.drainTaskConsumer(ctx); err != nil {
		return err
	}
	// 已领取任务退出后才开始 Node 关闭，保留其原有 Actor 投递能力。
	quiesceErr := cmods.quiesce(ctx)
	var discoveryErr error
	if discoveryRuntime != nil {
		discoveryErr = discoveryRuntime.MarkDraining(ctx)
	}
	if runtime != nil {
		runtime.setInstanceStatus(discovery.StatusDraining)
	}
	var hostErr error
	if host != nil {
		hostErr = host.drain(ctx)
	}
	// 先通知全部服务任务退出，再等原 Node Hook，避免 Hook 等待自己的任务。
	var tasksErr error
	if host != nil {
		tasksErr = host.quiesceTasks(ctx)
	}
	drainErr := errors.Join(quiesceErr, managementErr, discoveryErr, hostErr, tasksErr)
	return errors.Join(drainErr, cmods.waitQuiesced(ctx))
}

// Stop 具备幂等性，并负责完整的逆序关闭流程。
//
//	等待启动结束；并发 Stop 共享同一轮结果
//	  → finishWork：排水、任务退出、必要写回与传输确认
//	  → 停止服务资源 → 正常收尾成功时确认 NID 退出
//	  → 停止控制入口 → 取消根任务并等待实际退出
//	  → 关闭发送器、逆序执行 Setup 清理 → 成员标记 Stopping
//	  → 逆依赖停止 CMod → 清除运行时
//
// 正常排水、写回失败或任务尚未退出时保留所需资源，后续 Stop 从未完成阶段重试。
// ctx 取消不证明任务已经退出；致命身份丢失沿用独立异常收尾路径。
// 启动回滚或致命退出不登记正常退出确认。
func (server *Server) Stop(ctx context.Context) error {
	if server == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	server.mu.Lock()
	timeout := server.config.Runtime.Lifecycle.DrainTimeout
	server.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(timeout))
	defer cancel()
	return server.stop(ctx, ctx)
}

// stopAfterRun 只发起一次关闭。工作受总期限约束，进程退出必须等实际执行方返回。
func (server *Server) stopAfterRun() error {
	ctx, cancel := context.WithTimeout(context.Background(), effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
	defer cancel()
	err := server.stop(context.Background(), ctx)
	if err != nil {
		txlog.Error("服务关闭失败，进程必须非零退出", "app", server.config.AppID, "error", err)
	}
	return err
}

// stop 与并发入口共享同一轮结果。只有取得关闭权的一方才能用 workCtx 开始收尾。
func (server *Server) stop(waitCtx, workCtx context.Context) error {
	for {
		server.mu.Lock()
		if server.starting {
			done := server.startDone
			server.mu.Unlock()
			select {
			case <-done:
				continue
			case <-waitCtx.Done():
				return waitCtx.Err()
			}
		}
		if server.stopping {
			done := server.stopDone
			attempt := server.stopAttempt
			if attempt != nil {
				done = attempt.done
			}
			server.mu.Unlock()
			select {
			case <-done:
				if attempt != nil {
					return attempt.err
				}
				server.mu.Lock()
				err := server.stopErr
				server.mu.Unlock()
				return err
			case <-waitCtx.Done():
				return waitCtx.Err()
			}
		}
		server.stopping = true
		server.stopAttempt = &drainAttempt{done: make(chan struct{})}
		server.mu.Unlock()
		break
	}

	err := server.shutdown(workCtx, true)
	server.mu.Lock()
	server.stopErr = err
	server.stopAttempt.err = err
	close(server.stopAttempt.done)
	if errors.Is(err, errStopDeferred) {
		server.stopping = false
	} else {
		server.clearRuntimeLocked()
		close(server.stopDone)
	}
	server.mu.Unlock()
	return err
}

func (server *Server) shutdown(ctx context.Context, drain bool) (result error) {
	server.mu.Lock()
	finalizing := server.finalizing
	shutdownReporter := server.cmodHost
	selected := server.servicePhases
	server.mu.Unlock()
	// 写回失败也要带回已经发生的注销错误；读取结果不触发资源关闭。
	defer func() {
		result = errors.Join(result, shutdownReporter.shutdownError())
		// 已停止的服务已从运行列表移除，按本次选中的服务读取最终结果。
		for _, service := range server.services {
			if reporter, ok := service.(CModShutdownReporter); ok && selected[service.Spec().Name] != nil {
				if err := reporter.ShutdownError(); err != nil {
					result = errors.Join(result, err)
				}
			}
		}
	}()
	if !finalizing {
		err := server.finishWork(ctx, drain)
		if errors.Is(err, errStopDeferred) {
			return err
		}
		server.mu.Lock()
		server.finalizing, server.finalizeErr = true, err
		server.mu.Unlock()
	}
	server.mu.Lock()
	runtime := server.runtime
	host := server.host
	cmodHost := server.cmodHost
	discoveryRuntime := server.discovery
	controlServer := server.control
	err := server.finalizeErr
	server.mu.Unlock()

	if runtime != nil {
		if err := runtime.stopEntityCacheManagement(ctx, true); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}
	errs := []error{err}
	if !server.releaseDone {
		// 服务先关闭自身发送器；此时进程级传输入口仍需有效。
		if host != nil {
			stopCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
			stopErr := host.stop(stopCtx)
			cancel()
			if errors.Is(stopErr, errStopDeferred) {
				return errors.Join(err, stopErr)
			}
			errs = append(errs, stopErr)
		}
		server.mu.Lock()
		server.finalizeErr = errors.Join(errs...)
		// 正常收尾成功才能登记退出；启动回滚、致命退出不进入此分支。
		normalExit := drain && server.started && server.fatalErr == nil && server.finalizeErr == nil
		server.mu.Unlock()
		if normalExit {
			if confirmErr := cmodHost.confirmExit(ctx); confirmErr != nil {
				return errors.Join(errStopDeferred, confirmErr)
			}
		}
		if controlServer != nil {
			controlServer.stop()
		}
		// 根任务实际退出前保留 CMod 连接和存储；重试不再排水或 Flush。
		if runtime != nil && runtime.lifecycle != nil {
			waitCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
			waitErr := runtime.lifecycle.CancelAndWait(waitCtx)
			cancel()
			if waitErr != nil {
				return errors.Join(errStopDeferred, errors.Join(errs...), waitErr)
			}
		}
		for index := len(server.cleanups) - 1; index >= 0; index-- {
			server.cleanups[index]()
		}
		server.cleanups = nil
		if runtime != nil {
			runtime.setInstanceStatus(discovery.StatusStopping)
		}
		if discoveryRuntime != nil {
			statusCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
			errs = append(errs, discoveryRuntime.MarkStopping(statusCtx))
			cancel()
		}
		server.mu.Lock()
		server.releaseDone = true
		server.finalizeErr = errors.Join(errs...)
		server.mu.Unlock()
	}
	if cmodHost != nil {
		stopCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		stopErr := cmodHost.stop(stopCtx)
		cancel()
		if errors.Is(stopErr, component.ErrStopDeferred) {
			server.mu.Lock()
			server.finalizeErr = errors.Join(errs...)
			server.mu.Unlock()
			return errors.Join(errStopDeferred, errors.Join(errs...), stopErr)
		}
		errs = append(errs, stopErr)
	} else if discoveryRuntime != nil {
		closeCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		errs = append(errs, discoveryRuntime.Close(closeCtx))
		cancel()
	}
	server.mu.Lock()
	fatalErr := server.fatalErr
	server.mu.Unlock()
	return errors.Join(errors.Join(errs...), fatalErr)
}

// finishWork 由进程关闭流程调用；成功的组件阶段由 component.Host 记住。
// 这里停止业务任务、冲刷状态并确认传输输出；租约、存储绑定及连接留给 shutdown 释放。
//
//	正常运行收尾：
//	  Drain：关服务准入 → 排空任务消费回调 → 关 Actor 准入并排空已接纳工作
//	    → 确认 EntityCache 管理操作退出 → 取消并等待服务后台任务
//	    → 等完整 Node.Close → 等已接纳 Procedure → 服务 Flush
//	    → CMod 排水（最终写回）
//
// 启动回滚另补服务初始化清理和完整 Node.Close。
// 普通收尾失败保留依赖，已成功的组件阶段不因后续收尾失败重复执行。
// 致命退出可累计部分收尾错误后继续。
func (server *Server) finishWork(ctx context.Context, drain bool) error {
	server.mu.Lock()
	host, cmodHost, runtime := server.host, server.cmodHost, server.runtime
	fatal, ready := server.fatalErr != nil, server.started
	server.mu.Unlock()
	var errs []error

	if drain {
		drainCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		err := server.Drain(drainCtx)
		cancel()
		if err != nil && !fatal {
			return errors.Join(errStopDeferred, err)
		}
		errs = append(errs, err)
	}
	if !ready {
		if host != nil {
			if err := host.retryInitializationRollback(ctx); err != nil {
				return errors.Join(errStopDeferred, err)
			}
			host.beginDrain()
		}
		if err := server.drainTaskConsumer(ctx); err != nil && !fatal {
			return errors.Join(errStopDeferred, err)
		}
	}
	if runtime != nil {
		if err := runtime.stopEntityCacheManagement(ctx, false); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}
	if host != nil {
		tasksCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		err := host.quiesceTasks(tasksCtx)
		cancel()
		if err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}
	if !ready && host != nil {
		// host 只在全部 CMod 初始化成功后创建。Start 失败也须结束原 Hook，
		// 再关闭事务准入和执行最终 Flush；更早的初始化失败仍沿用原回滚。
		if err := errors.Join(cmodHost.quiesce(ctx), cmodHost.waitQuiesced(ctx)); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}

	// Submit 在独立执行上下文运行，不属于服务 Tasks；最终业务快照前必须等它完成。
	// 此时 Handler 与后台任务已退出，关闭根事务准入不会阻断它们的正常提交。
	if runtime != nil && runtime.transaction != nil {
		if err := runtime.transaction.Drain(ctx); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}

	if host != nil {
		flushCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		err := host.flush(flushCtx)
		cancel()
		if err != nil {
			if !fatal {
				return errors.Join(errStopDeferred, err)
			}
			errs = append(errs, err)
		}
	}
	if cmodHost != nil {
		drainCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout))
		err := cmodHost.drain(drainCtx)
		cancel()
		if err != nil && !fatal {
			return errors.Join(errStopDeferred, err)
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
