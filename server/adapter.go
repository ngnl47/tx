package server

import (
	"context"

	framework "github.com/ngnl47/tx/internal/framework"
)

type cmodAdapter struct {
	mod     CMod
	cluster *clusterCMod
}

func (adapter *cmodAdapter) Spec() framework.CModSpec {
	spec := adapter.mod.Spec()
	return framework.CModSpec{
		ID:         toFrameworkCModID(spec.ID),
		Requires:   toFrameworkCModIDs(spec.Requires),
		After:      toFrameworkCModIDs(spec.After),
		Components: toFrameworkComponentSpecs(spec.Components),
	}
}

func (adapter *cmodAdapter) Validate(runtime framework.CModContext) (err error) {
	defer framework.RecoverCapability(&err)
	validator, ok := adapter.mod.(CModValidator)
	if !ok || isNil(validator) {
		return nil
	}
	spec := adapter.mod.Spec()
	view := newContextView(runtime, "CMod \""+string(spec.ID)+"\"", spec.Requires)
	view.cluster = adapter.cluster
	view.validating = true
	return validator.Validate(view)
}

func (adapter *cmodAdapter) Start(runtime framework.CModContext) (err error) {
	defer framework.RecoverCapability(&err)
	spec := adapter.mod.Spec()
	view := newContextView(runtime, "CMod \""+string(spec.ID)+"\"", spec.Requires)
	view.cluster = adapter.cluster
	return adapter.mod.Start(view)
}

func (adapter *cmodAdapter) Open(ctx context.Context) (err error) {
	defer framework.RecoverCapability(&err)
	if opener, ok := adapter.mod.(CModOpener); ok {
		return opener.Open(ctx)
	}
	return nil
}

func (adapter *cmodAdapter) Quiesce(ctx context.Context) error {
	if closer, ok := adapter.mod.(CModQuiescer); ok {
		return closer.Quiesce(ctx)
	}
	return nil
}

func (adapter *cmodAdapter) WaitQuiesced(ctx context.Context) error {
	if closer, ok := adapter.mod.(CModQuiescer); ok {
		return closer.WaitQuiesced(ctx)
	}
	return nil
}

func (adapter *cmodAdapter) Drain(ctx context.Context) error {
	drainer, ok := adapter.mod.(CModDrainer)
	if !ok || isNil(drainer) {
		return nil
	}
	return drainer.Drain(ctx)
}

func (adapter *cmodAdapter) Stop(ctx context.Context) error {
	stopper, ok := adapter.mod.(CModStopper)
	if !ok || isNil(stopper) {
		return nil
	}
	return stopper.Stop(ctx)
}

func (adapter *cmodAdapter) ShutdownError() error {
	if reporter, ok := adapter.mod.(CModShutdownReporter); ok {
		return reporter.ShutdownError()
	}
	return nil
}

// ConfirmExit 只转交服务级 Node 的正常退出登记；其他 CMod 没有该职责。
func (adapter *cmodAdapter) ConfirmExit(ctx context.Context) error {
	if node, ok := adapter.mod.(*nodeCMod); ok {
		return node.ConfirmExit(ctx)
	}
	return nil
}
