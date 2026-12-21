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
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
)

// builtin 只把现有宿主管理的资源投影成可借用的能力。它不持有资源的关闭权。
type builtin struct {
	view      *contextView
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
		cmod.Define(framework.BuiltinSpec(framework.CModDiscovery), newBuiltin,
			cmod.Export("Discovery", func(m *builtin) discovery.Directory { return m.view.CModDiscovery() })),
		cmod.Define(framework.BuiltinSpec(framework.CModSessionID), newBuiltin,
			cmod.Export("SessionID", func(m *builtin) SessionIDAllocator { return m.view.CModSessionID() })),
		cmod.Define(framework.BuiltinSpec("due-cluster"), newBuiltin,
			cmod.Export("Cluster", func(m *builtin) *cluster.Resources { return m.view.CModCluster() })),
		cmod.Define(framework.BuiltinSpec("due-node"), newBuiltin,
			cmod.Export("Node", func(m *builtin) *actor.Node { return m.view.CModNode() })),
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
		case CModCluster:
			owner = a.cluster
			a.view.cluster = a.cluster
		case CModNode:
			node := &nodeCMod{service: service, cluster: a.cluster}
			a.view.node = node
			owner = node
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
