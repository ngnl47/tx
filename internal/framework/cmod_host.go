package framework

import (
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/assembly"
)

type cmodHost struct {
	mods      []*plannedOwner
	inputs    inputPhase
	execution quiesceGroup[cmod.Quiescer]
	nodes     []nodeProgress
	*component.Host
}

func (plan *assemblyPlan) newHost(server *Server) *cmodHost {
	host := &cmodHost{mods: plan.ordered, nodes: plan.nodes}
	// 配置选择已经冻结启动顺序。宿主只登记资源所有者，不再解析一次依赖。
	ordered := make([]component.Registration, 0, len(host.mods))
	for _, owner := range host.mods {
		if gate, ok := executionGate(owner.mod); ok {
			host.execution.add(owner.id, gate)
		}
		entry := component.Registration{ID: component.ID(owner.id)}
		switch current := owner.mod.(type) {
		case *ownedCMod:
			entry.Owner = current.owner
		case runtimeCMod:
			runtime := newCModContext(server)
			runtime.scope = owner.scope
			entry.Owner = &cmodLifecycleComponent{mod: current, runtime: runtime, views: owner.views}
			owner.views = nil
		}
		ordered = append(ordered, entry)
	}
	timeout := effectiveDrainTimeout(server.runtime.config.Runtime.Lifecycle.DrainTimeout)
	host.Host = component.NewHost(server.runtime.lifecycle, ordered, timeout)
	return host
}

// Start 仅把借用能力时的契约错误转为启动失败。
// Server 回滚时按 Host 已记录的实际启动进度释放所有者。
func (host *cmodHost) Start(ctx context.Context) (err error) {
	defer RecoverCapability(&err)
	return host.Host.Start(ctx)
}

// cmodHooks 只在实际所有者上查找可选阶段。正常退出确认仍由内部 Node 单独承担。
func cmodHooks(mod CMod) any {
	if current, ok := mod.(*ownedCMod); ok {
		if entry, ok := current.owner.(*assembly.Entry); ok {
			return entry.Module()
		}
		return current.owner
	}
	return mod
}

// open 等待全部服务绑定完成，再按既有依赖顺序开放通信入口。
func (host *cmodHost) open(ctx context.Context) error {
	for _, owner := range host.mods {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if opener, ok := cmodHooks(owner.mod).(cmod.Opener); ok {
			if err := opener.Open(ctx); err != nil {
				return fmt.Errorf("framework: open CMod %q: %w", owner.id, err)
			}
		}
	}
	return nil
}

func (host *cmodHost) quiesce(ctx context.Context) error {
	if host == nil {
		return nil
	}
	return host.execution.quiesce(ctx, "CMod")
}

func (host *cmodHost) waitQuiesced(ctx context.Context) error {
	if host == nil {
		return nil
	}
	return host.execution.wait(ctx, "CMod")
}

type cmodLifecycleComponent struct {
	mod     runtimeCMod
	runtime *cmodContext
	views   []*assembly.Entry
}

// shutdownError 在关闭返回前汇总旁路结果；不因读取结果跳过排水或释放依赖。
func (host *cmodHost) shutdownError() error {
	if host == nil {
		return nil
	}
	var errs []error
	for _, owner := range host.mods {
		if reporter, ok := cmodHooks(owner.mod).(CModShutdownReporter); ok {
			if err := reporter.ShutdownError(); err != nil {
				errs = append(errs, fmt.Errorf("framework: CMod %q shutdown: %w", owner.id, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (current *cmodLifecycleComponent) Validate() error {
	if validator, ok := current.mod.(CModValidator); ok {
		return validator.Validate(current.runtime)
	}
	return nil
}

func (current *cmodLifecycleComponent) Start(ctx component.Context) error {
	runtime := *current.runtime
	runtime.tasks = ctx.Tasks()
	if err := current.mod.Start(&runtime); err != nil {
		return err
	}
	for _, v := range current.views {
		if err := v.Publish(); err != nil {
			return err
		}
	}
	current.views = nil
	return nil
}

func (current *cmodLifecycleComponent) Drain(ctx context.Context) error {
	drainer, ok := current.mod.(CModDrainer)
	if !ok {
		return nil
	}
	return drainer.Drain(ctx)
}

func (current *cmodLifecycleComponent) Stop(ctx context.Context) error {
	stopper, ok := current.mod.(CModStopper)
	if !ok {
		return nil
	}
	return stopper.Stop(ctx)
}

// nodeHandoff 只在内置 Node 装配时取出。项目模组沿用公开排水回调。
type nodeHandoff interface {
	DrainResponses(context.Context) error
	ConfirmExit(context.Context) error
	Deregister(context.Context) error
}

// 每个实例的退出证明和登记撤销有各自的提交点。后续步骤失败不重发已经确认的动作。
type nodeProgress struct {
	id                 CModID
	owner              nodeHandoff
	confirmed, removed bool
}

func (h *cmodHost) handoff(ctx context.Context, check func() error) error {
	for i := range h.nodes {
		n := &h.nodes[i]
		if n.removed {
			continue
		}
		if !n.confirmed {
			if err := check(); err != nil {
				return err
			}
			if err := n.owner.ConfirmExit(ctx); err != nil {
				return fmt.Errorf("确认 %s 正常退出: %w", n.id, err)
			}
			n.confirmed = true
		}
		if err := check(); err != nil {
			return err
		}
		if err := n.owner.Deregister(ctx); err != nil {
			return fmt.Errorf("撤销 %s 业务登记: %w", n.id, err)
		}
		n.removed = true
	}
	return nil
}
