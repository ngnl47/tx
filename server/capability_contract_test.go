package server

import (
	"context"
	"strings"
	"testing"

	"github.com/ngnl47/tx/cmod"
)

// 服务初始化时的能力声明错误必须变成启动错误，并清理已经启动的服务。
func TestCapabilityFailureRollsBackStartedService(t *testing.T) {
	stopped := false
	server, err := New(Config{AppID: "capability-test"}).Services(
		ServiceRegistration{Spec: ServiceSpec{Name: "first"}, Instance: &capabilityTestService{stopped: &stopped}},
		ServiceRegistration{Spec: ServiceSpec{Name: "second"}, Instance: &initProbe{run: func(runtime Context) error {
			runtime.CModProcedure()
			return nil
		}}},
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = server.Start(context.Background(), RunOptions{Services: []string{"first", "second"}})
	if err == nil || !strings.Contains(err.Error(), "second") || !strings.Contains(err.Error(), "procedure") {
		t.Fatalf("启动错误 = %v", err)
	}
	if !stopped {
		t.Fatal("已启动服务未回滚")
	}
}

type capabilityTestService struct{ stopped *bool }

func (*capabilityTestService) Init(context.Context) error   { return nil }
func (s *capabilityTestService) Stop(context.Context) error { *s.stopped = true; return nil }

// Setup 的能力错误仍转回启动失败，已完成的绑定需要清理。
func TestCapabilityFailureAtSetup(t *testing.T) {
	cleaned := false
	app, err := New(Config{AppID: "capability-test"}).
		Services(ServiceRegistration{Spec: ServiceSpec{Name: "game"}, Instance: &initProbe{run: func(Context) error { return nil }}}).
		Setup(func(Context) (func(), error) { return func() { cleaned = true }, nil }).
		Setup(func(c Context) (func(), error) { c.CModProcedure(); return nil, nil }).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"game"}})
	if err == nil || !strings.Contains(err.Error(), "procedure") || !cleaned {
		t.Fatalf("启动错误 = %v, 已清理 = %v", err, cleaned)
	}
}

// 构造失败时计划可能还没有返回。Init 失败时，资源和 Setup 绑定已经建立。
func TestServiceStartupPreservesBusinessPanic(t *testing.T) {
	for _, stage := range []string{"Factory", "Init"} {
		t.Run(stage, func(t *testing.T) {
			marker := "business panic in " + stage
			project := Project{CMods: []cmod.Registration{
				cmod.Define(cmod.Spec{Name: "report"}, func(cmod.Unit) (*panicOwner, error) {
					if stage == "Factory" {
						panic(marker)
					}
					return &panicOwner{}, nil
				}),
			}}
			var bound, cleaned bool
			service := &panicService{marker: marker}
			app, err := project.New(Config{AppID: "panic-test"}).
				Setup(func(Context) (func(), error) {
					bound = true
					return func() { cleaned = true }, nil
				}).
				Services(ServiceRegistration{
					Spec:     ServiceSpec{Name: "game", Requires: []cmod.Requirement{cmod.Require("report")}},
					Instance: service,
				}).Build()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if got := recover(); got != marker {
					t.Fatalf("panic = %v", got)
				}
				wantStops := 0
				if stage == "Init" {
					wantStops = 1
				}
				if bound != (stage == "Init") || cleaned != bound || service.stops != wantStops || service.flushes != 0 {
					t.Fatalf("启动回滚错误，已绑定 %v，已清理 %v，Stop %d 次，Flush %d 次", bound, cleaned, service.stops, service.flushes)
				}
			}()
			_ = app.Start(t.Context(), RunOptions{Services: []string{"game"}})
		})
	}
}

type panicOwner struct{}

func (*panicOwner) Start(cmod.Context) error { return nil }

type panicService struct {
	marker         string
	stops, flushes int
}

func (s *panicService) Init(context.Context) error  { panic(s.marker) }
func (s *panicService) Stop(context.Context) error  { s.stops++; return nil }
func (s *panicService) Flush(context.Context) error { s.flushes++; return nil }
