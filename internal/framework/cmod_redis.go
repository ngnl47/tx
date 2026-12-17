package framework

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/metrics"
	txstorage "github.com/ngnl47/tx/storage"
)

func (server *Server) redisCMod() CMod {
	var unregister func()
	return &builtInCMod{
		spec: CModSpec{ID: CModRedisStorage},
		validate: func(CModContext) error {
			if len(server.config.Storage.Redis.Stores) == 0 {
				return fmt.Errorf("framework: redis stores are required")
			}
			if err := server.config.Storage.Redis.Validate(); err != nil {
				return err
			}
			return server.config.Runtime.Health.validate()
		},
		start: func(c CModContext) error {
			store := server.runtime.ensureStorage()
			var err error
			cfg := server.config.Runtime
			if cfg.Fusion.DirtyNamespace != "" && c.HasCMod(CModFusionStorage) {
				err = store.StartIndexedRedis(c.Tasks(), server.config.Storage.Redis, cfg.Fusion.DirtyNamespace, cfg.DelayTask.RouteType)
			} else {
				err = store.StartRedis(c.Tasks(), server.config.Storage.Redis)
			}
			if err != nil {
				return err
			}
			if err := startStorageHealth(c.Tasks(), store, server.config.Runtime.Health, txstorage.BackendRedis); err != nil {
				return err
			}
			unregister = metrics.RegisterStorageAdmission(txstorage.BackendRedis, store.AdmissionBlocked)
			return nil
		},
		stop: func(context.Context) error {
			if unregister != nil {
				unregister()
			}
			if server.runtime == nil || server.runtime.storage == nil {
				return nil
			}
			return server.runtime.storage.CloseRedis()
		},
	}
}
