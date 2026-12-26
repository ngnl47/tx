package server

import (
	"context"
	"strings"
	"testing"

	framework "github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/sessionid"
)

func TestBuilderConstructsAndStartsServer(t *testing.T) {
	started := false
	registration := ServiceRegistration{
		Spec: ServiceSpec{Name: "game"},
		Instance: &initProbe{run: func(runtime Context) error {
			if runtime.AppID() != "ant-test" {
				t.Fatalf("AppID = %q", runtime.AppID())
			}
			started = true
			return nil
		}},
	}

	server, err := New(Config{AppID: "ant-test"}).Services(registration).Build()
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	if err := server.Start(context.Background(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if !started {
		t.Fatal("service was not started")
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop returned error: %v", err)
	}
}

func TestRunOptionsPublishClonedInstanceEndpoints(t *testing.T) {
	var runtime Context
	server, err := New(Config{AppID: "ant-test"}).Services(ServiceRegistration{
		Spec: ServiceSpec{Name: "agent"},
		Instance: &initProbe{run: func(current Context) error {
			runtime = current
			return nil
		}},
	}).Build()
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	endpoints := map[string]string{"agent.tcp": "10.0.0.7:9000"}
	if err := server.Start(context.Background(), RunOptions{
		Services:         []string{"agent"},
		ServiceEndpoints: map[string]map[string]string{"agent": endpoints},
	}); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	endpoints["agent.tcp"] = "tampered-input"
	instance := runtime.Instance()
	if got := instance.Endpoints["agent.tcp"]; got != "10.0.0.7:9000" {
		t.Fatalf("agent.tcp = %q, want 10.0.0.7:9000", got)
	}
	instance.Endpoints["agent.tcp"] = "tampered-result"
	if got := runtime.Instance().Endpoints["agent.tcp"]; got != "10.0.0.7:9000" {
		t.Fatalf("second agent.tcp = %q, want 10.0.0.7:9000", got)
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop returned error: %v", err)
	}
}

func TestSetupContextStorageReportsUnavailableKernel(t *testing.T) {
	err := func() (err error) {
		defer framework.RecoverCapability(&err)
		newSetupContext(nil).Storage()
		return nil
	}()
	if err == nil {
		t.Fatal("缺少能力错误")
	}
}

func TestServiceContextRejectsUndeclaredCMod(t *testing.T) {
	registration := ServiceRegistration{
		Spec: ServiceSpec{Name: "game"},
		Instance: &initProbe{run: func(runtime Context) error {
			runtime.CModProcedure()
			return nil
		}},
	}

	server, err := New(Config{AppID: "ant-test"}).Services(registration).Build()
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	err = server.Start(context.Background(), RunOptions{Services: []string{"game"}})
	if err == nil {
		t.Fatal("Start succeeded")
	}
	for _, fragment := range []string{"game", string(CModProcedure), "declared"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("Start error = %q, want fragment %q", err, fragment)
		}
	}
}

func TestServiceContextRequiresExplicitSessionIDCMod(t *testing.T) {
	allocator := sessionIDAllocatorFake{}
	kernel := &sessionIDContextKernel{allocator: allocator}
	view := &contextView{kernel: kernel, owner: "login"}

	err := func() (err error) {
		defer framework.RecoverCapability(&err)
		view.CModSessionID()
		return nil
	}()
	if err == nil {
		t.Fatal("缺少未声明能力错误")
	}
	for _, fragment := range []string{"login", string(CModSessionID), "declared"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("CModSessionID error = %q, want fragment %q", err, fragment)
		}
	}
}

func TestServiceContextExposesDeclaredSessionIDCMod(t *testing.T) {
	allocator := sessionIDAllocatorFake{}
	view := &contextView{kernel: &sessionIDContextKernel{allocator: allocator, direct: true}, owner: "login"}

	got := view.CModSessionID()
	if id, err := got.AllocateSessionID(context.Background()); err != nil || id <= 0 || id > sessionid.MaxSessionID {
		t.Fatalf("AllocateSessionID = %d, %v, want positive JavaScript-safe value", id, err)
	}
}

type sessionIDContextKernel struct {
	framework.Context
	direct    bool
	allocator sessionid.Allocator
}

func (kernel *sessionIDContextKernel) HasCMod(id framework.CModID) bool {
	return id == framework.CModSessionID && kernel.direct
}

func (kernel *sessionIDContextKernel) SessionIDs() sessionid.Allocator {
	return kernel.allocator
}

type initProbe struct{ run func(Context) error }

func (p *initProbe) Init(ctx context.Context) error {
	return p.run(ServiceContext(ctx))
}

// sessionIDAllocatorFake 仅用于能力声明与转发测试。
type sessionIDAllocatorFake struct{}

func (sessionIDAllocatorFake) AllocateSessionID(context.Context) (int64, error) {
	return 17, nil
}
