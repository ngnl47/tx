package framework

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/entitycache"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/sessionid"
)

// instanceRuntime 只保存一个服务实例的资源。进程身份与根生命周期由宿主借出。
type instanceRuntime struct {
	id, name  string
	endpoints map[string]string
	members   *membership.Handle
	*runtime
	provider          *runtimeAccess
	rpc               *txrpc.Host
	rpcEndpoint       string
	rpcIngress        atomic.Pointer[lifecycle.Ingress]
	rpcClient         *txrpc.ClientPool
	config            Config
	selection         AssemblySelection
	types             meta.TypeRegistry
	writeBackModes    map[CModID]struct{}
	storage           *storageRuntime
	transaction       *txn.Runtime
	commitParticipant txn.CommitParticipant

	entityCacheMu       sync.Mutex
	entityCache         *entitycache.Runtime
	entityCacheDraining bool
	entityCacheClosed   bool
}

type runtime struct {
	instances []*instanceRuntime
	// 启动装配与服务能力绑定，运行期不重新配置。
	reportFatal   func(error)
	serviceAccess map[string]*runtimeAccess
	servicePhases map[string]*servicePhase
	selectedCMods map[CModID]struct{}
	config        Config
	lifecycle     *lifecycle.WaitGroupContext
	directory     *discovery.ServiceDirectory

	accessClosed atomic.Bool

	sessionIDMu sync.RWMutex
	sessionIDs  *sessionIDRuntime

	instanceMu sync.RWMutex
	instance   discovery.Instance
}

func (runtime *runtime) hasCMod(id CModID) bool {
	if runtime == nil {
		return false
	}
	_, ok := runtime.selectedCMods[id]
	return ok
}

func (runtime *runtime) instanceSnapshot() discovery.Instance {
	if runtime == nil {
		return discovery.Instance{}
	}
	runtime.instanceMu.RLock()
	defer runtime.instanceMu.RUnlock()
	instance := runtime.instance
	instance.Services = append([]string(nil), instance.Services...)
	instance.Endpoints = maps.Clone(instance.Endpoints)
	return instance
}

func (runtime *runtime) setInstance(instance discovery.Instance) {
	if runtime == nil {
		return
	}
	runtime.instanceMu.Lock()
	runtime.instance = cloneRuntimeInstance(instance)
	runtime.instanceMu.Unlock()
}

func (runtime *runtime) setInstanceStatus(status discovery.Status) {
	if runtime == nil {
		return
	}
	runtime.instanceMu.Lock()
	runtime.instance.Status = status
	runtime.instanceMu.Unlock()
}

func (runtime *instanceRuntime) ensureStorage() *storageRuntime {
	if runtime == nil {
		return nil
	}
	if runtime.storage == nil {
		runtime.storage = newStorageRuntime(runtime.lifecycle)
	}
	return runtime.storage
}

func (runtime *runtime) setSessionIDs(allocator *sessionIDRuntime) {
	if runtime == nil {
		return
	}
	runtime.sessionIDMu.Lock()
	runtime.sessionIDs = allocator
	runtime.sessionIDMu.Unlock()
}

func (runtime *runtime) sessionIDsSnapshot() sessionid.Allocator {
	if runtime == nil {
		return nil
	}
	runtime.sessionIDMu.RLock()
	defer runtime.sessionIDMu.RUnlock()
	if runtime.sessionIDs == nil {
		return nil
	}
	return runtime.sessionIDs
}

func (runtime *runtime) enableSessionIDs() {
	if runtime == nil {
		return
	}
	runtime.sessionIDMu.RLock()
	allocator := runtime.sessionIDs
	runtime.sessionIDMu.RUnlock()
	allocator.enable()
}

func (runtime *runtime) closeSessionIDs() {
	if runtime == nil {
		return
	}
	runtime.sessionIDMu.RLock()
	allocator := runtime.sessionIDs
	runtime.sessionIDMu.RUnlock()
	allocator.close()
}

func (runtime *runtime) clearSessionIDs() {
	if runtime == nil {
		return
	}
	runtime.sessionIDMu.Lock()
	allocator := runtime.sessionIDs
	runtime.sessionIDs = nil
	runtime.sessionIDMu.Unlock()
	allocator.close()
}

func cloneRuntimeInstance(instance discovery.Instance) discovery.Instance {
	instance.Services = append([]string(nil), instance.Services...)
	instance.Endpoints = maps.Clone(instance.Endpoints)
	return instance
}

// 所有实例的独立 Submit 均结束后，服务才可执行最终快照或回滚。
func (r *runtime) drainTransactions(ctx context.Context) error {
	var errs []error
	for _, inst := range r.instances {
		if err := inst.transaction.Drain(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
