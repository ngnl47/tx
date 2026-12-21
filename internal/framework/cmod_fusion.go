package framework

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/metrics"
)

func (inst *instanceRuntime) fusionCMod() CMod {
	var unregister func()
	return &builtInCMod{
		spec: CModSpec{
			ID: CModFusionStorage,
			Components: []ComponentSpec{
				{Role: "scheduler", Name: "delay"},
			},
		},
		validate: func(CModContext) error {
			if inst.types == nil {
				return errors.New("generated type registry is required")
			}
			if err := inst.config.Runtime.DelayTask.validate(); err != nil {
				return err
			}
			if err := inst.config.Runtime.Scheduler.validate(); err != nil {
				return err
			}
			return inst.config.Runtime.Fusion.Validate(inst.types)
		},
		start: func(c CModContext) error {
			store := inst.storage
			if store == nil {
				return errors.New("storage runtime is not configured")
			}
			if err := store.StartFusion(c.Tasks(), inst.config.Runtime.storageOptions(), inst.types); err != nil {
				return err
			}
			if err := store.StartDelayTaskDispatcher(c.Tasks()); err != nil {
				return err
			}
			if err := store.PrepareDelayScheduler(inst.config.Runtime.storageOptions()); err != nil {
				return err
			}
			if err := store.StartDelayScheduler(c.Tasks()); err != nil {
				return err
			}
			if stats := store.FusionStats(); stats != nil {
				unregister = metrics.RegisterFusionStats(stats)
			}
			return nil
		},
		stop: func(context.Context) error {
			if unregister != nil {
				unregister()
			}
			return nil
		},
		drain: func(ctx context.Context) error {
			if inst.storage == nil {
				return nil
			}
			drainCtx, cancel := context.WithTimeout(ctx, effectiveDrainTimeout(inst.config.Runtime.Lifecycle.DrainTimeout))
			defer cancel()
			return inst.storage.DrainDelayTaskDispatcher(drainCtx)
		},
	}
}
