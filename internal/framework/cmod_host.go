package framework

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/lifecycle"
)

type cmodHost struct {
	mods           []CMod
	host           *component.Host
	resolveErr     error
	cleanupTimeout time.Duration
}

func newCModHost(startup context.Context, runtime CModContext, graph cmodGraph) *cmodHost {
	components := make([]component.Component, 0, len(graph.ordered))
	roots := make([]component.Root, 0, len(graph.ordered))
	for _, mod := range graph.ordered {
		adapter := &cmodLifecycleComponent{mod: mod, runtime: runtime, startup: startup}
		components = append(components, adapter)
		roots = append(roots, component.Root{Source: "server", ID: component.ID(mod.Spec().ID)})
	}
	resolved, err := component.Resolve(components, roots)
	if err != nil {
		return &cmodHost{resolveErr: fmt.Errorf("framework: prepare CMod host: %w", err)}
	}
	var timeout time.Duration
	if current, ok := runtime.(*cmodContext); ok && current.runtime != nil {
		timeout = current.runtime.config.Runtime.Lifecycle.DrainTimeout
	}
	return &cmodHost{host: component.NewHost(cmodRootLifecycle(runtime), resolved), mods: graph.ordered, cleanupTimeout: effectiveDrainTimeout(timeout)}
}

// open 等待全部服务绑定完成，再按既有依赖顺序开放通信入口。
func (host *cmodHost) open(ctx context.Context) error {
	for _, mod := range host.mods {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if opener, ok := mod.(CModOpener); ok {
			if err := opener.Open(ctx); err != nil {
				return fmt.Errorf("framework: open CMod %q: %w", mod.Spec().ID, err)
			}
		}
	}
	return nil
}

func (host *cmodHost) start() error {
	if host == nil {
		return errors.New("framework: CMod host is nil")
	}
	if host.resolveErr != nil {
		return host.resolveErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), host.cleanupTimeout)
	defer cancel()
	return host.host.Start(ctx)
}

func (host *cmodHost) quiesce(ctx context.Context) error {
	if host == nil {
		return nil
	}
	var errs []error
	for i := len(host.mods) - 1; i >= 0; i-- {
		if closer, ok := host.mods[i].(CModQuiescer); ok {
			if err := closer.Quiesce(ctx); err != nil {
				errs = append(errs, fmt.Errorf("framework: quiesce CMod %q: %w", host.mods[i].Spec().ID, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (host *cmodHost) waitQuiesced(ctx context.Context) error {
	if host == nil {
		return nil
	}
	var errs []error
	for i := len(host.mods) - 1; i >= 0; i-- {
		if closer, ok := host.mods[i].(CModQuiescer); ok {
			if err := closer.WaitQuiesced(ctx); err != nil {
				errs = append(errs, fmt.Errorf("framework: wait CMod %q: %w", host.mods[i].Spec().ID, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (host *cmodHost) drain(ctx context.Context) error {
	if host == nil || host.host == nil {
		return nil
	}
	return host.host.Drain(ctx)
}

func (host *cmodHost) stop(ctx context.Context) error {
	if host == nil || host.host == nil {
		return nil
	}
	return host.host.Stop(ctx)
}

type cmodLifecycleComponent struct {
	startup context.Context
	mod     CMod
	runtime CModContext
}

// shutdownError 在关闭返回前汇总旁路结果；不因读取结果跳过排水或释放依赖。
func (host *cmodHost) shutdownError() error {
	if host == nil {
		return nil
	}
	var errs []error
	for _, mod := range host.mods {
		if reporter, ok := mod.(CModShutdownReporter); ok {
			if err := reporter.ShutdownError(); err != nil {
				errs = append(errs, fmt.Errorf("framework: CMod %q shutdown: %w", mod.Spec().ID, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (current *cmodLifecycleComponent) Spec() component.Spec {
	spec := current.mod.Spec()
	return component.Spec{
		ID:       component.ID(spec.ID),
		Requires: componentIDs(spec.Requires),
		After:    componentIDs(spec.After),
	}
}

func (current *cmodLifecycleComponent) Validate(runtime component.Context) error {
	validator, ok := current.mod.(CModValidator)
	if !ok {
		return nil
	}
	return validator.Validate(current.context(runtime.Tasks()))
}

func (current *cmodLifecycleComponent) Start(runtime component.Context) error {
	if err := context.Cause(current.startup); err != nil {
		return err
	}
	return current.mod.Start(current.context(runtime.Tasks()))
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

func (current *cmodLifecycleComponent) context(tasks lifecycle.Tasks) CModContext {
	if runtime, ok := current.runtime.(*cmodContext); ok && runtime != nil {
		return newCModContextWithTasks(runtime.server, tasks)
	}
	return current.runtime
}

func cmodRootLifecycle(runtime CModContext) *lifecycle.WaitGroupContext {
	current, ok := runtime.(*cmodContext)
	if !ok || current == nil || current.runtime == nil {
		return nil
	}
	return current.runtime.lifecycle
}

// confirmExit 在整个进程的正常排水和业务收尾成功后执行，早于依赖释放。
func (h *cmodHost) confirmExit(ctx context.Context) error {
	if h == nil {
		return nil
	}
	for _, mod := range h.mods {
		if confirmer, ok := mod.(interface{ ConfirmExit(context.Context) error }); ok {
			if err := confirmer.ConfirmExit(ctx); err != nil {
				return fmt.Errorf("确认 %s 正常退出: %w", mod.Spec().ID, err)
			}
		}
	}
	return nil
}
