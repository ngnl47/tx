package framework

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/metrics"
)

func (server *Server) discoveryCMod(observe func(string, []string) error) CMod {
	var unregister func()
	return &builtInCMod{
		spec: CModSpec{ID: CModDiscovery, After: []CModID{CModRPC}},
		validate: func(CModContext) error {
			if _, err := server.config.Discovery.Etcd.Normalize(); err != nil {
				return fmt.Errorf("discovery config: %w", err)
			}
			return nil
		},
		start: func(CModContext) error {
			if err := server.startDiscovery(); err != nil {
				return err
			}
			if observe != nil {
				instance := server.runtime.instanceSnapshot()
				if err := observe(instance.ID, instance.Services); err != nil {
					return fmt.Errorf("framework: observe instance: %w", err)
				}
			}
			unregister = metrics.RegisterDiscoverySnapshot(server.discovery.WatchSnapshot)
			return nil
		},
		stop: func(ctx context.Context) error {
			if unregister != nil {
				unregister()
			}
			if server.discovery == nil {
				return nil
			}
			return server.discovery.Close(ctx)
		},
	}
}
