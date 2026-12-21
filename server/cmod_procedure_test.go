package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/txn"
)

func TestCModProcedureBuilderRequiresWriteBack(t *testing.T) {
	mod, err := NewCModProcedureBuilder().Build()
	if err == nil || mod != nil {
		t.Fatalf("Build() = %#v, %v", mod, err)
	}
	if !strings.Contains(err.Error(), "writeback") {
		t.Fatalf("Build error = %q", err)
	}
}

func TestCModProcedureBuilderRejectsTypedNilComponents(t *testing.T) {
	var writeBack *procedureWriteBackFake
	if mod, err := NewCModProcedureBuilder().WriteBack(writeBack).Build(); err == nil || mod != nil {
		t.Fatalf("typed-nil writeBack Build() = %#v, %v", mod, err)
	}

}

func TestCModProcedureDeclaresStableTopology(t *testing.T) {
	mod, err := NewCModProcedureBuilder().
		WriteBack(&procedureWriteBackFake{}).
		Build()
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	spec := mod.kernel.Spec()
	if spec.ID != toFrameworkCModID(CModProcedure) {
		t.Fatalf("CMod ID = %q", spec.ID)
	}
	if len(spec.Components) != 2 || spec.Components[0].Role != "transaction" || spec.Components[1].Role != "writeback" {
		t.Fatalf("components = %#v", spec.Components)
	}
}

func TestCModProcedureStartsBeforeServiceInitAndDrainsWriteBack(t *testing.T) {
	events := &procedureEvents{}
	mod, err := NewCModProcedureBuilder().WriteBack(&procedureWriteBackFake{events: events}).Build()
	if err != nil {
		t.Fatalf("Build CModProcedure: %v", err)
	}
	server, err := New(Config{AppID: "ant-test"}).
		Services(ServiceRegistration{
			Spec:     ServiceSpec{Name: "game", Requires: []cmod.Requirement{mod}},
			Instance: &procedureService{events: events},
		}).
		Build()
	if err != nil {
		t.Fatalf("Build Ant server: %v", err)
	}
	if err := server.Start(context.Background(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatalf("Start Ant server: %v", err)
	}
	if err := server.Drain(context.Background()); err != nil {
		t.Fatalf("Drain Ant server: %v", err)
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop Ant server: %v", err)
	}
	want := []string{"writeback:validate", "writeback:start", "service:init", "service:start", "writeback:drain", "writeback:stop"}
	if got := events.values(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

type procedureService struct {
	CMods  struct{ Procedure txn.Executor }
	events *procedureEvents
}

func (s *procedureService) Init(context.Context) error {
	if s.CMods.Procedure == nil {
		return errors.New("服务初始化前未取得事务能力")
	}
	s.events.add("service:init")
	return nil
}

func (s *procedureService) Start(context.Context) error {
	s.events.add("service:start")
	return nil
}

type procedureWriteBackFake struct{ events *procedureEvents }

func (*procedureWriteBackFake) ComponentSpec() ComponentSpec {
	return ComponentSpec{Role: "writeback", Name: "test"}
}

func (writeBack *procedureWriteBackFake) Validate(CModProcedureContext) error {
	writeBack.events.add("writeback:validate")
	return nil
}

func (writeBack *procedureWriteBackFake) Start(runtime CModProcedureContext) error {
	if runtime.Executor() == nil {
		return context.Canceled
	}
	writeBack.events.add("writeback:start")
	return nil
}

func (writeBack *procedureWriteBackFake) Drain(context.Context) error {
	writeBack.events.add("writeback:drain")
	return nil
}

func (writeBack *procedureWriteBackFake) Stop(context.Context) error {
	writeBack.events.add("writeback:stop")
	return nil
}

type procedureEvents struct {
	mu     sync.Mutex
	events []string
}

func (events *procedureEvents) add(value string) {
	if events == nil {
		return
	}
	events.mu.Lock()
	events.events = append(events.events, value)
	events.mu.Unlock()
}

func (events *procedureEvents) values() []string {
	if events == nil {
		return nil
	}
	events.mu.Lock()
	defer events.mu.Unlock()
	return append([]string(nil), events.events...)
}
