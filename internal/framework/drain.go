package framework

import (
	"context"
	"errors"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/control"
	"github.com/ngnl47/tx/modules/discovery"
)

var errDrainNotStarted = errors.New("framework: drain has not started")

const defaultDrainTimeout = 5 * time.Minute

// 每次尝试只有一个执行者。关闭 done 后结果固定，旧观察者不跟随显式重试。
type shutdownAttempt struct {
	done chan struct{}
	err  error
}

// 主动排水可先于完整关闭。等待接续的关闭者绑定本轮首次收尾结果，
// 即使某个等待者晚于下一轮重试才被调度，也不会读到新结果。
type drainAttempt struct {
	shutdownAttempt
	deadline time.Time
	// 下列字段由 Server.mu 保护。
	waiters      int
	continuation *shutdownAttempt
}

// 交接刚成功、原等待者尚未取得关闭权时，新到的 Stop 也必须沿用这一轮。
func (a *drainAttempt) needsJoin() bool {
	if a == nil || a.continuation != nil {
		return false
	}
	if !a.completed() {
		return true
	}
	return a.err == nil && a.waiters != 0
}

func (a *shutdownAttempt) finish(err error) {
	a.err = err
	close(a.done)
}

func (a *shutdownAttempt) completed() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

func (a *shutdownAttempt) wait(ctx context.Context) error {
	if a.completed() {
		return a.err
	}
	select {
	case <-a.done:
		return a.err
	case <-ctx.Done():
		txlog.DebugContext(ctx, "shutdown observer stopped waiting", "err", ctx.Err())
		return ctx.Err()
	}
}

// 与完整关闭在同一把锁下登记。尚未就绪时的失败不能占用正式运行的排水机会。
func (server *Server) reserveDrainLocked(ctx context.Context) (*drainAttempt, bool) {
	current := server.drainAttempt
	if server.stopping || server.finalizing || current != nil && (!current.completed() || current.err == nil) {
		return current, false
	}
	if !server.starting && !server.started {
		return nil, false
	}
	deadline, _ := ctx.Deadline()
	current = &drainAttempt{shutdownAttempt: shutdownAttempt{done: make(chan struct{})}, deadline: deadline}
	server.drainAttempt = current
	if server.starting {
		current.finish(lifecycle.ErrNotReady)
		return current, false
	}
	return current, true
}

func (server *Server) drainTimeout() time.Duration {
	server.mu.Lock()
	defer server.mu.Unlock()
	return effectiveDrainTimeout(server.config.Runtime.Lifecycle.DrainTimeout)
}

// BeginDrain 只接受运维命令。控制请求返回或断开不取消已接受的排水。
func (server *Server) BeginDrain(context.Context) error {
	timeout := server.drainTimeout()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	server.mu.Lock()
	attempt, owner := server.reserveDrainLocked(ctx)
	server.mu.Unlock()
	if !owner {
		cancel()
		return nil
	}
	go func() {
		defer cancel()
		if err := server.runDrain(ctx, attempt); err != nil {
			txlog.Error("server drain failed", "timeout", timeout, "err", err)
		}
	}()
	return nil
}

// Drain 同步执行业务排水和交接。已有执行者时，调用方只能限制自己等待的时间。
func (server *Server) Drain(ctx context.Context) error {
	if server == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, server.drainTimeout())
	defer cancel()
	server.mu.Lock()
	attempt, owner := server.reserveDrainLocked(ctx)
	server.mu.Unlock()
	if attempt == nil {
		return nil
	}
	if !owner {
		return attempt.wait(ctx)
	}
	return server.runDrain(ctx, attempt)
}

func (server *Server) runDrain(ctx context.Context, attempt *drainAttempt) error {
	err := server.handoff(ctx)
	// 发布结果与致命失效在同一把锁下定序。已经完成的交接不受物理清理结果影响。
	server.mu.Lock()
	if err == nil {
		err = server.handoffErrorLocked(ctx)
	}
	attempt.finish(err)
	server.mu.Unlock()
	return err
}

// 发现层先结束本地身份，监听任务稍后才报告致命错误。交接不能依赖这段调度顺序。
func (server *Server) handoffErrorLocked(ctx context.Context) error {
	if server.discovery != nil {
		if err := server.discovery.Err(); errors.Is(err, discovery.ErrRuntimeIdentityLost) {
			return err
		}
	}
	return errors.Join(ctx.Err(), server.fatalErr)
}

// handoff 在 Control 和进程根仍有效时完成业务责任。只有当前排水执行者能推进交接。
func (server *Server) handoff(ctx context.Context) error {
	var ingressErr error
	if !server.ingressDone {
		ingressErr = server.drainIngress(ctx)
		server.ingressDone = ingressErr == nil
	}
	if err := server.finishWork(ctx, ingressErr); err != nil {
		return err
	}
	check := func() error {
		server.mu.Lock()
		defer server.mu.Unlock()
		return server.handoffErrorLocked(ctx)
	}
	if server.cmodHost != nil {
		if err := server.cmodHost.confirmExits(ctx, check); err != nil {
			return err
		}
		if server.discovery == nil {
			return server.cmodHost.deregisterStandalone(ctx, check)
		}
	}
	if err := check(); err != nil {
		return err
	}
	if server.discovery != nil {
		// 所有宿主确认完毕后统一撤销进程租约。借用的客户端和控制口留给物理关闭。
		return server.discovery.Runtime.Close(ctx)
	}
	return nil
}

// WaitDrained 只等待进入本方法时的交接尝试，不取得执行权。
func (server *Server) WaitDrained(ctx context.Context) error {
	server.mu.Lock()
	attempt := server.drainAttempt
	server.mu.Unlock()
	if attempt == nil {
		return errDrainNotStarted
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return attempt.wait(ctx)
}

// Status 反映各入口共用的排水进度，交接完成后仍可查询，物理释放由 Stop 负责。
func (server *Server) Status() control.Status {
	server.mu.Lock()
	attempt := server.drainAttempt
	server.mu.Unlock()
	switch {
	case attempt == nil:
		return control.Status{State: control.StateRunning}
	case !attempt.completed():
		return control.Status{State: control.StateDraining}
	case attempt.err != nil:
		return control.Status{State: control.StateFailed, Error: attempt.err.Error()}
	default:
		return control.Status{State: control.StateDrained}
	}
}

func effectiveDrainTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return defaultDrainTimeout
	}
	return timeout
}
