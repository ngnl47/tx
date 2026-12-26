package framework

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/component"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
)

var errStopDeferred = errors.New("framework: shutdown deferred; resources retained for retry")

// 只有排水执行者可以推进本阶段。写回和交接必须等待本地准入封闭与在途工作结束。
func (server *Server) drainIngress(ctx context.Context) error {
	runtime := server.runtime
	discoveryRuntime := server.discovery
	host := server.host
	cmods := server.cmodHost
	host.beginDrain()
	var managementErr error
	if runtime != nil {
		// 发号可能等待外部 I/O，先取消才能让已接纳的 Login 请求退出。
		// 仅关闭新 Session 发号，不取消其他已接纳业务的执行上下文。
		runtime.closeSessionIDs()
		managementErr = runtime.stopEntityCacheManagement(ctx, false)
	}
	if err := cmods.inputs.drain(ctx); err != nil {
		return errors.Join(errStopDeferred, managementErr, err)
	}
	// 主动输入全部退出后，再关闭其依赖的执行入口。
	quiesceErr := cmods.quiesce(ctx)
	var discoveryErr error
	if discoveryRuntime != nil && !server.drainingPublished {
		discoveryErr = discoveryRuntime.MarkDraining(ctx)
		server.drainingPublished = discoveryErr == nil
	}
	if runtime != nil {
		runtime.setInstanceStatus(discovery.StatusDraining)
	}
	var hostErr, tasksErr error
	if host != nil {
		hostErr = host.drain(ctx)
		// 先通知全部服务任务退出，再等 ActorRuntime 关闭钩子，避免 Hook 等待自己的任务。
		tasksErr = host.quiesceTasks(ctx)
	}
	drainErr := errors.Join(quiesceErr, managementErr, discoveryErr, hostErr, tasksErr)
	return errors.Join(drainErr, cmods.waitQuiesced(ctx))
}

// Stop 具备幂等性，并负责完整的逆序关闭流程。
//
//	等待启动结束；并发 Stop 共享同一轮结果
//	  → 共用排水 → 等事务与在途响应 → 必要写回 → 正常退出证明与注销
//	  → 发布 Drained → 停止服务资源
//	  → 停止控制入口 → 取消根任务并等待实际退出
//	  → 关闭发送器、逆序执行 Setup 清理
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
	return server.stop(ctx, false)
}

// stopAfterRun 只发起一次关闭。工作受总期限约束，进程退出必须等实际执行方返回。
func (server *Server) stopAfterRun() error {
	err := server.stop(context.Background(), true)
	if err != nil {
		txlog.Error("服务关闭失败，进程必须非零退出", "app", server.config.AppID, "error", err)
	}
	return err
}

// 只有执行者可以推进工作。Run 不使用信号上下文或工作期限截断对执行者的等待。
func (server *Server) stop(ctx context.Context, fromRun bool) error {
	workCtx, cancel := context.WithTimeout(ctx, server.drainTimeout())
	defer cancel()
	waitCtx := workCtx
	if fromRun {
		waitCtx = context.Background()
	}

	server.mu.Lock()
	if server.starting {
		done := server.startDone
		server.mu.Unlock()
		select {
		case <-done:
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
		server.mu.Lock()
	}
	// 根取消可能来自尚未完成物理释放的 Stop。Run 被唤醒后只取原结果。
	rootStopped := fromRun && server.stopAttempt != nil && server.runtime != nil && server.runtime.lifecycle.Canceled()
	if server.stopping || rootStopped {
		attempt, err := server.stopAttempt, server.stopErr
		server.mu.Unlock()
		if attempt != nil {
			return attempt.wait(waitCtx)
		}
		return err
	}

	// 排水已有执行者时，所有 Stop 先只观察。最后一个等待者离开也不影响原工作。
	entry := server.drainAttempt
	if entry.needsJoin() {
		entry.waiters++
		server.mu.Unlock()
		err := entry.wait(waitCtx)
		server.mu.Lock()
		entry.waiters--
		if waitCtx.Err() != nil {
			server.mu.Unlock()
			return waitCtx.Err()
		}
		if err != nil {
			server.mu.Unlock()
			return errors.Join(errStopDeferred, err)
		}
		if entry.continuation != nil {
			attempt := entry.continuation
			server.mu.Unlock()
			return attempt.wait(waitCtx)
		}
		// 交接成功和取得完整关闭权之间不能重开预算。
		var cancelJoin context.CancelFunc
		workCtx, cancelJoin = context.WithDeadline(workCtx, entry.deadline)
		defer cancelJoin()
	}

	entry, owner := server.reserveDrainLocked(workCtx)
	attempt := &shutdownAttempt{done: make(chan struct{})}
	if entry != nil && entry.waiters > 0 && entry.continuation == nil {
		entry.continuation = attempt
	}
	server.stopping = true
	server.stopAttempt = attempt
	server.mu.Unlock()

	if owner {
		server.runDrain(workCtx, entry)
	}
	err := server.shutdown(workCtx, true)
	server.mu.Lock()
	server.stopErr = err
	attempt.finish(err)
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
		var err error
		if drain && server.started {
			// 执行者已返回，Drained 与 Stop 读取同一结果。失败时仅显式重试未完成的阶段。
			err = server.drainAttempt.err
			server.mu.Lock()
			fatal := server.fatalErr != nil
			server.mu.Unlock()
			if err != nil && (!fatal || errors.Is(err, errStopDeferred)) {
				return errors.Join(errStopDeferred, err)
			}
		} else {
			// 启动回滚及其续做不签发正常交接证明。
			err = server.finishWork(ctx, nil)
			if errors.Is(err, errStopDeferred) {
				return err
			}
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

	// 迟到的成功确认仍然有效，但不能据此在已用尽的预算里开始释放。
	if ctx.Err() != nil {
		return errors.Join(errStopDeferred, err, ctx.Err())
	}
	if !server.releaseDone {
		if runtime != nil {
			if cacheErr := runtime.stopEntityCacheManagement(ctx, true); cacheErr != nil {
				return errors.Join(errStopDeferred, err, cacheErr)
			}
		}
		// 服务先释放自身资源，依赖仍由宿主持有。
		if host != nil {
			stopErr := host.stop(ctx)
			if errors.Is(stopErr, errStopDeferred) {
				return errors.Join(err, stopErr)
			}
			// 服务已全部结束。将最终结果交给宿主，续做控制口或根任务时不再叠加同一错误。
			err = errors.Join(err, stopErr)
			server.mu.Lock()
			server.host = nil
			server.finalizeErr = err
			server.mu.Unlock()
		}
		if ctx.Err() != nil {
			return errors.Join(errStopDeferred, err, ctx.Err())
		}
		if controlServer != nil {
			// WaitDrained 可能已取得交接结果但尚未发送。此时不能取消根任务。
			if stopErr := controlServer.Shutdown(ctx); stopErr != nil {
				return errors.Join(errStopDeferred, err, stopErr)
			}
		}
		// 根任务实际退出前保留 CMod 连接和存储；重试不再排水或 Flush。
		if runtime != nil && runtime.lifecycle != nil {
			waitErr := runtime.lifecycle.CancelAndWait(ctx)
			if waitErr != nil {
				return errors.Join(errStopDeferred, err, waitErr)
			}
		}
		for len(server.cleanups) > 0 {
			if ctx.Err() != nil {
				return errors.Join(errStopDeferred, err, ctx.Err())
			}
			last := len(server.cleanups) - 1
			server.cleanups[last]()
			server.cleanups = server.cleanups[:last]
		}
		if ctx.Err() != nil {
			return errors.Join(errStopDeferred, err, ctx.Err())
		}
		if runtime != nil {
			runtime.setInstanceStatus(discovery.StatusStopping)
		}
		server.releaseDone = true
	}
	if cmodHost != nil {
		stopErr := cmodHost.Stop(ctx)
		if errors.Is(stopErr, component.ErrStopDeferred) {
			return errors.Join(errStopDeferred, err, stopErr)
		}
		err = errors.Join(err, stopErr)
	} else if discoveryRuntime != nil {
		err = errors.Join(err, discoveryRuntime.Close(ctx))
	}
	server.mu.Lock()
	fatalErr := server.fatalErr
	server.mu.Unlock()
	return errors.Join(err, fatalErr)
}

// finishWork 由正常交接或启动回滚调用。已成功的阶段不因后续失败重复执行。
// 致命失效仍尽力完成写回，但不得签发正常退出证明。
func (server *Server) finishWork(ctx context.Context, ingressErr error) error {
	server.mu.Lock()
	host, cmodHost, runtime := server.host, server.cmodHost, server.runtime
	fatal, ready := server.fatalErr != nil, server.started
	server.mu.Unlock()
	var errs []error
	if ingressErr != nil {
		if !fatal || errors.Is(ingressErr, errStopDeferred) {
			return errors.Join(errStopDeferred, ingressErr)
		}
		errs = append(errs, ingressErr)
	}
	if !ready && host != nil {
		if err := host.retryInitializationRollback(ctx); err != nil {
			return errors.Join(errStopDeferred, err)
		}
		// 整批开放前已有服务可能启动了监听。回滚也先关闭接入，再等待后台任务和最终快照。
		host.beginDrain()
		if cmodHost != nil {
			if err := cmodHost.inputs.drain(ctx); err != nil {
				return errors.Join(errStopDeferred, err)
			}
		}
		if err := host.drain(ctx); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}
	if (!ready || fatal) && runtime != nil {
		if err := runtime.stopEntityCacheManagement(ctx, false); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}
	if (!ready || fatal) && host != nil {
		err := host.quiesceTasks(ctx)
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

	// 执行结束后 gRPC 可能仍在编码或发送。会话退役和最终快照必须等业务 RPC 收尾。
	if runtime != nil {
		for _, inst := range runtime.instances {
			if inst.rpc == nil {
				continue
			}
			txlog.DebugContext(ctx, "rpc host drain started", "instanceID", inst.id, "endpoint", inst.rpcEndpoint)
			err := inst.rpc.Stop(ctx)
			txlog.DebugContext(ctx, "rpc host drain returned", "instanceID", inst.id, "endpoint", inst.rpcEndpoint, "err", err)
			if err != nil {
				if ctx.Err() != nil || !fatal {
					return errors.Join(errStopDeferred, err)
				}
				errs = append(errs, err)
			}
		}
	}
	// Submit 在独立执行上下文运行，不属于服务 Tasks；最终业务快照前必须等它完成。
	// 此时 Handler 与后台任务已退出，关闭根事务准入不会阻断它们的正常提交。
	if runtime != nil {
		if err := runtime.drainTransactions(ctx); err != nil {
			return errors.Join(errStopDeferred, err)
		}
	}

	if host != nil {
		err := host.flush(ctx)
		if err != nil {
			if !fatal {
				return errors.Join(errStopDeferred, err)
			}
			errs = append(errs, err)
		}
	}
	if cmodHost != nil {
		err := cmodHost.Drain(ctx)
		if err != nil && !fatal {
			return errors.Join(errStopDeferred, err)
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
