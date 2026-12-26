package server

import (
	"context"
	"fmt"
	"reflect"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/internal/assembly"
	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
)

// builtin 只把现有宿主管理的资源投影成可借用的能力。它不持有资源的关闭权。
type builtin struct {
	view      *contextView
	locator   *locatorCMod
	actors    *actorRuntimeCMod
	oneway    *oneWayCMod
	options   OneWayOptions
	host      *entityHostCMod
	procedure *ProcedureRegistration
}

func (*builtin) Start(cmod.Context) error    { return nil }
func newBuiltin(cmod.Unit) (*builtin, error) { return new(builtin), nil }

// 内置与项目定义进入同一张图。排序边不启用可选的 RPC 或存储。
func builtins() []cmod.Registration {
	return []cmod.Registration{
		cmod.Define(framework.BuiltinSpec(framework.CModRedisStorage), newBuiltin,
			cmod.Export("Redis", func(m *builtin) RedisStorage { return m.view.CModRedisStorage() })),
		cmod.Define(framework.BuiltinSpec(framework.CModMongoStorage), newBuiltin,
			cmod.Export("Mongo", func(m *builtin) MongoStorage { return m.view.CModMongoStorage() })),
		cmod.Define(framework.BuiltinSpec(framework.CModFusionStorage), newBuiltin,
			cmod.Export("Fusion", func(m *builtin) FusionStorage { return m.view.CModFusionStorage() })),
		cmod.Define(framework.BuiltinSpec(framework.CModRPC), newBuiltin,
			cmod.Export("RPC", func(m *builtin) txrpc.Registrar { return m.view.CModRPC() })),
		cmod.Define(framework.BuiltinSpec(framework.CModRPCClient), newBuiltin,
			cmod.Export("RPCClient", func(m *builtin) txrpc.Client { return m.view.CModRPCClient() })),
		cmod.Define(framework.BuiltinSpec(framework.CModDiscovery), newBuiltin,
			cmod.Export("Discovery", func(m *builtin) framework.InstanceDirectory { return m.view.directory() })),
		cmod.Define(framework.BuiltinSpec(framework.CModLocator), newBuiltin,
			cmod.Export("Locator", func(m *builtin) *cluster.Locations { return m.locator.owner.Locations })),
		cmod.Define(framework.BuiltinSpec(framework.CModSessionID), newBuiltin,
			cmod.Export("SessionID", func(m *builtin) SessionIDAllocator { return m.view.CModSessionID() })),
		cmod.Define(framework.BuiltinSpec(framework.CModEntityHost), newBuiltin,
			cmod.Export("EntityHost", func(m *builtin) *EntityHost { return m.host.bindings })),
		cmod.Define(framework.BuiltinSpec(framework.CModOneWay), func(o OneWayOptions) (*builtin, error) { return &builtin{options: o}, nil },
			cmod.Export("OneWay", func(m *builtin) *cluster.OneWay { return m.oneway.owner.OneWay })),
		cmod.Define(framework.BuiltinSpec(framework.CModActorRuntime), newBuiltin,
			cmod.Export("ActorRuntime", func(m *builtin) *actor.Runtime { return m.actors.engine.View() })),
		cmod.Define(framework.BuiltinSpec(framework.CModProcedure),
			func(o *ProcedureRegistration) (*builtin, error) {
				if o.kernel == nil {
					return nil, fmt.Errorf("server: procedure registration is required")
				}
				return &builtin{procedure: o}, nil
			}, cmod.Export("Procedure", func(m *builtin) txn.Executor { return m.view.CModProcedure() })),
	}
}

func (a *serviceAdapter) Assemble(ctx context.Context, batch *assembly.Batch) ([]framework.CMod, error) {
	plan, err := a.catalog.Resolve(a.registration.Spec, a.defaults)
	if err != nil {
		return nil, err
	}
	prepared, err := batch.Prepare(ctx, assembly.Instance{Plan: plan, Service: a.registration.Instance})
	if err != nil {
		return nil, err
	}
	a.plan = plan
	a.prepared = prepared
	service := plan.ServiceName()
	a.view.instance = a
	a.view.owner = fmt.Sprintf("service %q", service)
	var owners []framework.CMod
	for _, entry := range prepared.Modules {
		id := framework.CModID(entry.Name)
		m, internal := entry.Module().(*builtin)
		if !internal {
			owners = append(owners, framework.RegisterOwner(framework.CModSpec{ID: framework.CModID("project:" + service + "/" + entry.Name)}, entry))
			continue
		}
		m.view = &a.source
		var owner framework.CMod
		switch CModID(id) {
		case CModLocator:
			m.locator = &a.locator
			owner = &a.locator
		case CModOneWay:
			wire := &a.oneway
			wire.service = service
			if m.options.ReceiveActors {
				if !plan.Allows(string(CModEntityHost)) || !plan.Allows(string(CModActorRuntime)) || !plan.Allows(string(CModLocator)) {
					return nil, fmt.Errorf("server: service %q 的 oneway 接收 Actor 消息需要直接声明 entity-host、actor-runtime 和 locator", service)
				}
				wire.host = &a.host
				a.host.receives = true
				if plan.Allows(string(CModRPCClient)) && plan.Allows(string(CModOneWay)) {
					wire.gateClient = a.source.CModRPCClient
				}
			}
			m.oneway = wire
			owner = wire
		case CModEntityHost:
			a.host.locator = &a.locator
			a.host.actors = &a.actors
			m.host = &a.host
			owner = &a.host
		case CModActorRuntime:
			a.actors.service = service
			m.actors = &a.actors
			owner = &a.actors
		case CModProcedure:
			// 同一份参数不可在两个实例上启动。独立参数也可能指向同一可变写回组件。
			if err := batch.Claim(m.procedure.kernel, service+"/procedure"); err != nil {
				return nil, err
			}
			if wb := m.procedure.writeBack; wb != nil && reflect.TypeOf(wb).Kind() == reflect.Pointer {
				if err := batch.Claim(wb, service+"/procedure/writeback"); err != nil {
					return nil, err
				}
			}
			owner = m.procedure.kernel
		}
		owners = append(owners, framework.Borrow(id, owner, entry))
	}
	prepared.Modules = nil
	return owners, nil
}
