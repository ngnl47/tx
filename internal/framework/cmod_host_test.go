package framework

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
)

func TestCModHostValidatesAllBeforeStartingAny(t *testing.T) {
	wantErr := errors.New("fusion config is invalid")
	events := []string{}
	host := newCModHost(&Server{runtime: &runtime{}}, []CMod{
		&cmodLifecycleFake{id: "redis", events: &events},
		&cmodLifecycleFake{id: "fusion", validateErr: wantErr, events: &events},
	})

	err := host.Start(t.Context())
	if !errors.Is(err, wantErr) {
		t.Fatalf("start error = %v, want %v", err, wantErr)
	}
	if len(events) != 0 {
		t.Fatalf("events = %v, want no start before validation completes", events)
	}
}

func TestCModHostRollsBackStartedModulesInReverseOrder(t *testing.T) {
	wantErr := errors.New("transaction start failed")
	events := []string{}
	host := newCModHost(&Server{runtime: &runtime{}}, []CMod{
		&cmodLifecycleFake{id: "redis", events: &events},
		&cmodLifecycleFake{id: "fusion", events: &events},
		&cmodLifecycleFake{id: "transaction", startErr: wantErr, events: &events},
	})

	err := host.Start(t.Context())
	if !errors.Is(err, wantErr) {
		t.Fatalf("start error = %v, want %v", err, wantErr)
	}
	want := []string{"start:redis", "start:fusion", "start:transaction", "stop:transaction", "stop:fusion", "stop:redis"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestCModHostDrainsAndStopsInReverseOrder(t *testing.T) {
	events := []string{}
	host := newCModHost(&Server{runtime: &runtime{}}, []CMod{
		&cmodLifecycleFake{id: "redis", events: &events},
		&cmodLifecycleFake{id: "fusion", events: &events},
		&cmodLifecycleFake{id: "transaction", events: &events},
	})
	if err := host.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := host.Drain(context.Background()); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	want := []string{
		"start:redis", "start:fusion", "start:transaction",
		"drain:transaction", "drain:fusion", "drain:redis",
		"stop:transaction", "stop:fusion", "stop:redis",
	}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestCModHostStopsOwnedTasksBeforeRollbackDependencies(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	t.Cleanup(func() {
		root.Cancel()
		root.WaitDoneAndWaitGroupWait()
	})
	server := &Server{runtime: &runtime{lifecycle: root}}
	taskStarted := make(chan struct{})
	taskStopped := make(chan struct{})
	owner := &ownedTaskCMod{taskStarted: taskStarted, taskStopped: taskStopped}
	host := newCModHost(server, []CMod{
		owner,
		&cmodLifecycleFake{id: "failure", startErr: errors.New("failed"), events: &[]string{}},
	})

	err := host.Start(t.Context())
	if err == nil {
		t.Fatal("start error = nil, want failure")
	}
	select {
	case <-taskStopped:
	case <-time.After(time.Second):
		t.Fatal("owned task was not stopped during rollback")
	}
	if !owner.stopObservedTaskExit {
		t.Fatal("CMod Stop ran before its owned task exited")
	}
}

type cmodLifecycleFake struct {
	id          CModID
	validateErr error
	startErr    error
	events      *[]string
}

type ownedTaskCMod struct {
	taskStarted          chan struct{}
	taskStopped          chan struct{}
	stopObservedTaskExit bool
}

func (*ownedTaskCMod) Spec() CModSpec { return CModSpec{ID: "owner"} }

func (mod *ownedTaskCMod) Start(runtime CModContext) error {
	return runtime.Tasks().Go(func(ctx context.Context) {
		close(mod.taskStarted)
		<-ctx.Done()
		close(mod.taskStopped)
	})
}

func (mod *ownedTaskCMod) Stop(context.Context) error {
	select {
	case <-mod.taskStopped:
		mod.stopObservedTaskExit = true
	default:
	}
	return nil
}

func (fake *cmodLifecycleFake) Spec() CModSpec { return CModSpec{ID: fake.id} }

func (fake *cmodLifecycleFake) Validate(runtime CModContext) error {
	if runtime.Tasks() != nil {
		return errors.New("预检阶段取得了进程的任务登记入口")
	}
	return fake.validateErr
}

func (fake *cmodLifecycleFake) Start(CModContext) error {
	*fake.events = append(*fake.events, "start:"+string(fake.id))
	return fake.startErr
}

func (fake *cmodLifecycleFake) Drain(context.Context) error {
	*fake.events = append(*fake.events, "drain:"+string(fake.id))
	return nil
}

func (fake *cmodLifecycleFake) Stop(context.Context) error {
	*fake.events = append(*fake.events, "stop:"+string(fake.id))
	return nil
}

// 组件宿主用例直接提供已经选好的物理所有者。
func newCModHost(server *Server, mods []CMod) *cmodHost {
	scope := fixtureInstance(server.runtime)
	scope.config = server.config
	scope.types = server.types
	plan := assemblyPlan{ordered: fixtureOwnersForHost(mods, scope)}
	return plan.newHost(server)
}

func fixtureOwnersForHost(mods []CMod, scope *instanceRuntime) []*plannedOwner {
	var owners []*plannedOwner
	for _, mod := range mods {
		id := mod.Spec().ID
		owners = append(owners, &plannedOwner{id: id, name: id, mod: mod, scope: scope})
	}
	return owners
}

// 内核单元夹具只有一个实例。组合测试通过正式装配建立多个作用域。
func fixtureInstance(r *runtime) *instanceRuntime {
	if len(r.instances) == 0 {
		r.instances = []*instanceRuntime{{runtime: r, config: r.config, selection: AssemblySelection{cmods: cmodSelection{ids: r.selectedCMods}}}}
	}
	return r.instances[0]
}

func fixtureContext(server *Server) *cmodContext {
	c := newCModContext(server)
	c.scope = fixtureInstance(server.runtime)
	return c
}
