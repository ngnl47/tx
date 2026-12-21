package framework

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/metrics"
	txstorage "github.com/ngnl47/tx/storage"
)

func (inst *instanceRuntime) redisCMod() CMod {
	var unregister func()
	return &builtInCMod{
		spec: CModSpec{ID: CModRedisStorage},
		validate: func(CModContext) error {
			if len(inst.config.Storage.Redis.Stores) == 0 {
				return fmt.Errorf("framework: redis stores are required")
			}
			if err := inst.config.Storage.Redis.Validate(); err != nil {
				return err
			}
			return inst.config.Runtime.Health.validate()
		},
		start: func(c CModContext) error {
			store := inst.ensureStorage()
			var err error
			cfg := inst.config.Runtime
			if cfg.Fusion.DirtyNamespace != "" && c.HasCMod(CModFusionStorage) {
				err = store.StartIndexedRedis(c.Tasks(), inst.config.Storage.Redis, cfg.Fusion.DirtyNamespace, cfg.DelayTask.RouteType)
			} else {
				err = store.StartRedis(c.Tasks(), inst.config.Storage.Redis)
			}
			if err != nil {
				return err
			}
			if err := startStorageHealth(c.Tasks(), store, inst.config.Runtime.Health, txstorage.BackendRedis); err != nil {
				return err
			}
			unregister = metrics.RegisterStorageAdmission(txstorage.BackendRedis, store.AdmissionBlocked)
			return nil
		},
		stop: func(context.Context) error {
			if unregister != nil {
				unregister()
			}
			if inst.storage == nil {
				return nil
			}
			return inst.storage.CloseRedis()
		},
	}
}
