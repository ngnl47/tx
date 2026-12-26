package framework

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/txn"
	txstorage "github.com/ngnl47/tx/storage"
)

func lifecycleRoot(ctx context.Context) *lifecycle.WaitGroupContext {
	if ctx == nil {
		ctx = context.Background()
	}
	return lifecycle.NewWaitGroupContext(context.WithoutCancel(ctx))
}

func selectedServiceNames(services []Service) []string {
	names := make([]string, 0, len(services))
	for _, service := range services {
		names = append(names, service.Spec().Name)
	}
	return names
}

func (server *Server) startDiscovery() error {
	instance := server.runtime.instanceSnapshot()
	discoveryRuntime, err := newDiscovery(server.runtime.lifecycle, server.config.Discovery.Etcd, server.config.AppID, instance)
	if err != nil {
		return fmt.Errorf("framework: initialize discovery: %w", err)
	}
	server.discovery = discoveryRuntime
	server.runtime.setInstance(discoveryRuntime.Instance())
	server.runtime.directory = discoveryRuntime.Directory()
	if err := server.runtime.lifecycle.Go(func(ctx context.Context) {
		select {
		case <-ctx.Done():
			return
		case <-discoveryRuntime.Done():
		}
		err := discoveryRuntime.Err()
		if errors.Is(err, discovery.ErrRuntimeClosed) {
			return
		}
		if errors.Is(err, discovery.ErrRuntimeIdentityLost) {
			txlog.ErrorContext(ctx, "service discovery runtime identity lost", "err", err)
			server.reportFatal(err)
		}
	}); err != nil {
		return fmt.Errorf("framework: observe discovery runtime: %w", err)
	}
	if err := server.runtime.lifecycle.Go(func(ctx context.Context) {
		if err := discoveryRuntime.Watch(ctx); err != nil && !errors.Is(err, context.Canceled) {
			txlog.ErrorContext(ctx, "service discovery watch stopped", "err", err)
		}
	}); err != nil {
		return fmt.Errorf("framework: start discovery watch: %w", err)
	}
	readyTimeout := server.config.Discovery.Etcd.DialTimeout
	if readyTimeout <= 0 {
		readyTimeout = 5 * time.Second
	}
	readyCtx, cancelReady := context.WithTimeout(context.Background(), readyTimeout)
	defer cancelReady()
	if err := discoveryRuntime.WaitReady(readyCtx); err != nil {
		return fmt.Errorf("framework: wait discovery snapshot: %w", err)
	}
	return nil
}

func (inst *instanceRuntime) startTransaction(indexed bool) error {
	config := inst.config.Runtime.Transaction
	if indexed {
		inst.transaction = txn.NewFusionRuntime(inst.storage)
	} else {
		inst.transaction = txn.NewRuntime()
	}
	return inst.transaction.ConfigureAsync(config.Module.Async)
}

func startStorageHealth(tasks lifecycle.Tasks, store *storageRuntime, config HealthConfig, backend txstorage.Backend) error {
	if tasks == nil || store == nil {
		return errors.New("framework: storage health dependencies are not configured")
	}
	return tasks.Go(func(ctx context.Context) {
		ticker := time.NewTicker(config.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				probeCtx, cancel := context.WithTimeout(ctx, config.Timeout)
				_ = store.ProbeBackend(probeCtx, backend)
				cancel()
			}
		}
	})
}

// configureInstances 在创建任何资源前转换全部选中实例的配置。
// 同一进程只允许一套日志、关闭期限、发现身份和事务调试开关。
func (server *Server) configureInstances(ctx context.Context, plan *assemblyPlan) error {
	base := server.config
	process := Config{AppID: base.AppID}
	var discoverySet, debugSet bool
	for i, inst := range plan.instances {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		name := plan.services[i].Name
		cfg := base
		if server.configProvider != nil {
			var err error
			cfg, err = server.configProvider(inst.selection)
			if err != nil {
				return fmt.Errorf("framework: resolve CMod config for %q: %w", name, err)
			}
			if err = cfg.Validate(); err != nil {
				return fmt.Errorf("framework: service %q: %w", name, err)
			}
			if cfg.AppID != base.AppID {
				return fmt.Errorf("framework: CMod config provider changed app ID from %q to %q for %q", base.AppID, cfg.AppID, name)
			}
		}
		id, err := discovery.NewInstanceID(cfg.AppID)
		if err != nil {
			return fmt.Errorf("framework: 为服务 %q 创建实例身份: %w", name, err)
		}
		inst.name, inst.id = name, id
		inst.config = cfg.clone()
		if i == 0 {
			process.Log = cfg.Log
			process.Runtime.Lifecycle = cfg.Runtime.Lifecycle
		} else if process.Runtime.Lifecycle != cfg.Runtime.Lifecycle || !reflect.DeepEqual(process.Log, cfg.Log) {
			return fmt.Errorf("framework: 服务 %q 的进程日志或关闭期限不一致", name)
		}
		if inst.selection.HasCMod(CModDiscovery) {
			if discoverySet && !reflect.DeepEqual(process.Discovery, cfg.Discovery) {
				return fmt.Errorf("framework: 服务 %q 的进程发现配置不一致", name)
			}
			process.Discovery = inst.config.Discovery
			discoverySet = true
		}
		if inst.selection.HasCMod(CModProcedure) {
			debug := cfg.Runtime.Transaction.Module.Debug
			if debugSet && process.Runtime.Transaction.Module.Debug != debug {
				return fmt.Errorf("framework: 服务 %q 的事务调试配置不一致", name)
			}
			process.Runtime.Transaction.Module.Debug = debug
			debugSet = true
		}
	}
	if debugSet {
		txn.Configure(process.Runtime.Transaction.Module)
	}
	// Stop 可能在配置转换期间到达，只发布完整的进程配置。
	server.mu.Lock()
	server.config = process
	server.mu.Unlock()
	return nil
}
