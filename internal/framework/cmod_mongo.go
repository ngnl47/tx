package framework

import (
	"context"

	"github.com/ngnl47/tx/metrics"
	txstorage "github.com/ngnl47/tx/storage"
)

func (inst *instanceRuntime) mongoCMod() CMod {
	var unregister func()
	return &builtInCMod{
		spec: CModSpec{ID: CModMongoStorage},
		validate: func(CModContext) error {
			if err := validateStorageRoutes("mongo", inst.config.Storage.MongoDB); err != nil {
				return err
			}
			return inst.config.Runtime.Health.validate()
		},
		start: func(c CModContext) error {
			store := inst.ensureStorage()
			if err := store.StartMongo(c.Tasks(), inst.config.Storage.MongoDB); err != nil {
				return err
			}
			if err := store.InitializeMongoIndexes(c.Tasks(), inst.config.Storage.MongoDB, inst.types); err != nil {
				return err
			}
			if err := startStorageHealth(c.Tasks(), store, inst.config.Runtime.Health, txstorage.BackendMongo); err != nil {
				return err
			}
			unregister = metrics.RegisterStorageAdmission(txstorage.BackendMongo, store.AdmissionBlocked)
			return nil
		},
		stop: func(ctx context.Context) error {
			if unregister != nil {
				unregister()
			}
			if inst.storage == nil {
				return nil
			}
			return inst.storage.CloseMongo(ctx)
		},
	}
}
