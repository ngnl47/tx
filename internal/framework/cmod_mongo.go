package framework

import (
	"context"

	"github.com/ngnl47/tx/metrics"
	txstorage "github.com/ngnl47/tx/storage"
)

func (server *Server) mongoCMod() CMod {
	var unregister func()
	return &builtInCMod{
		spec: CModSpec{ID: CModMongoStorage},
		validate: func(CModContext) error {
			if err := validateStorageRoutes("mongo", server.config.Storage.MongoDB); err != nil {
				return err
			}
			return server.config.Runtime.Health.validate()
		},
		start: func(c CModContext) error {
			store := server.runtime.ensureStorage()
			if err := store.StartMongo(c.Tasks(), server.config.Storage.MongoDB); err != nil {
				return err
			}
			if err := store.InitializeMongoIndexes(c.Tasks(), server.config.Storage.MongoDB, server.types); err != nil {
				return err
			}
			if err := startStorageHealth(c.Tasks(), store, server.config.Runtime.Health, txstorage.BackendMongo); err != nil {
				return err
			}
			unregister = metrics.RegisterStorageAdmission(txstorage.BackendMongo, store.AdmissionBlocked)
			return nil
		},
		stop: func(ctx context.Context) error {
			if unregister != nil {
				unregister()
			}
			if server.runtime == nil || server.runtime.storage == nil {
				return nil
			}
			return server.runtime.storage.CloseMongo(ctx)
		},
	}
}
