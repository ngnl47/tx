package framework

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	"github.com/ngnl47/tx/internal/assembly"
)

// assemblyPlan 在读取配置前冻结资源顺序和各服务的直接授权。授权不从进程选择集合反推。
type assemblyPlan struct {
	services  []Spec
	instances []*instanceRuntime
	ordered   []*plannedOwner
	hosts     []entityProgress
	process   map[CModID]struct{}
}

// plannedOwner 把物理登记与资源归属放在一起。仅进程资源可向多个实例发布视图。
type plannedOwner struct {
	id    CModID
	name  CModID
	mod   CMod
	scope *instanceRuntime
	views []*assembly.Entry
}

// Borrow 将声明中的借用视图挂到实际资源上。一个物理所有者可以向多个实例交付独立视图。
func Borrow(id CModID, owner CMod, view *assembly.Entry) CMod {
	return &borrowedCMod{id: id, owner: owner, view: view}
}

type borrowedCMod struct {
	id    CModID
	owner CMod
	view  *assembly.Entry
}

func (m *borrowedCMod) Spec() CModSpec { return CModSpec{ID: m.id} }

func (server *Server) assemble(ctx context.Context, options RunOptions, services []Service) (*assemblyPlan, error) {
	shared := server.processCMods(options)
	plan := &assemblyPlan{process: make(map[CModID]struct{})}
	owners := make(map[CModID]*plannedOwner)
	var ids []string
	var schedule assembly.Schedule
	var batch assembly.Batch
	for _, service := range services {
		var mods []CMod
		if assembler, ok := service.(interface {
			Assemble(context.Context, *assembly.Batch) ([]CMod, error)
		}); ok {
			var err error
			mods, err = assembler.Assemble(ctx, &batch)
			if err != nil {
				return nil, fmt.Errorf("framework: assemble service %q: %w", service.Spec().Name, err)
			}
		}
		spec := service.Spec()
		spec.Direct = slices.Clone(spec.Direct)
		plan.services = append(plan.services, spec)
		inst := &instanceRuntime{types: server.types, writeBackModes: writeBackModes(spec)}
		plan.instances = append(plan.instances, inst)
		available := map[CModID]CMod{CModRPC: &unaryHostCMod{inst: inst, options: options}, CModRPCClient: inst.rpcClientCMod()}
		for _, m := range inst.storageCMods() {
			available[m.Spec().ID] = m
		}
		local := make(map[CModID]bool, len(mods))
		names := make([]CModID, 0, len(mods))
		localIDs := make([]string, 0, len(mods))
		for i, mod := range mods {
			if isNilInterface(mod) {
				return nil, fmt.Errorf("framework: service %q CMod is nil", spec.Name)
			}
			id := mod.Spec().ID
			name := id
			var view *assembly.Entry
			var scope *instanceRuntime
			if use, ok := mod.(*borrowedCMod); ok {
				mod = use.owner
				if mod == nil {
					mod = shared[id]
					if mod == nil {
						mod = available[id]
					}
				}
				if mod == nil {
					return nil, fmt.Errorf("framework: missing owner %q for service %q", id, spec.Name)
				}
				if shared[id] == nil {
					id = CModID(string(id) + ":" + spec.Name)
					scope = inst
				}
				view = use.view
			} else if available[id] != nil || shared[id] != nil {
				return nil, fmt.Errorf("framework: duplicate CMod %q in service %q", id, spec.Name)
			}
			owner := owners[id]
			conflict := owner != nil && (reflect.TypeOf(mod).Kind() != reflect.Pointer || owner.mod != mod)
			if spec.Plan != nil {
				name = CModID(spec.Plan.ModuleName(i))
			}
			if local[name] || conflict {
				return nil, fmt.Errorf("framework: duplicate CMod %q in service %q", id, spec.Name)
			}
			names = append(names, name)
			local[name] = true
			localIDs = append(localIDs, string(id))
			if owner == nil {
				// 只有内置实体宿主的实际所有者有权签发退出证明。项目模组即使有同名方法也不参与。
				switch name {
				case CModEntityHost:
					n, ok := mod.(entityHandoff)
					if !ok || scope == nil || isNilInterface(n) {
						return nil, fmt.Errorf("framework: service %q 缺少实体交接能力", spec.Name)
					}
					plan.hosts = append(plan.hosts, entityProgress{id: id, owner: n})
				case CModProcedure:
					if proc, ok := mod.(*procedureCMod); !ok || proc == nil || scope == nil {
						return nil, fmt.Errorf("framework: service %q 缺少事务收尾能力", spec.Name)
					}
				}
				if err := validateComponentSpecs(string(id), mod.Spec().Components); err != nil {
					return nil, err
				}
				owner = &plannedOwner{id: id, name: name, mod: mod, scope: scope}
				owners[id] = owner
				ids = append(ids, string(id))
				if shared[id] != nil {
					plan.process[id] = struct{}{}
				}
			}
			if view != nil {
				owner.views = append(owner.views, view)
			}
		}
		inst.selection = NewAssemblySelection(names, []string{spec.Name})
		if len(services) > 1 && spec.Plan != nil {
			schedule.Include(spec.Plan, localIDs)
		}
		for _, id := range spec.Direct {
			if !local[id] {
				return nil, fmt.Errorf("framework: service %q has no direct CMod %q", spec.Name, id)
			}
		}
	}

	ordered := ids
	if len(services) > 1 {
		// 只补齐跨实例的进程依赖。实例内的存储、事务顺序由各自的图决定。
		for _, name := range ids {
			for _, prior := range BuiltinSpec(owners[CModID(name)].name).After {
				if id := CModID(prior); shared[id] != nil && owners[id] != nil {
					schedule.After(name, prior)
				}
			}
		}
		var err error
		ordered, err = schedule.Order(ids)
		if err != nil {
			return nil, err
		}
	}
	for _, name := range ordered {
		plan.ordered = append(plan.ordered, owners[CModID(name)])
	}
	return plan, nil
}

func (plan *assemblyPlan) ownerIDs() []string {
	ids := make([]string, len(plan.ordered))
	for i, o := range plan.ordered {
		ids[i] = string(o.id)
	}
	return ids
}
