package framework

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	txlog "github.com/ngnl47/tx/log"
)

func TestBuiltInCModsRespectSelectedDependencies(t *testing.T) {
	plan, err := (&Server{}).assemble(t.Context(), RunOptions{}, []Service{
		testService{spec: Spec{Name: "login", Direct: []CModID{CModSessionID}}},
		testService{spec: Spec{Name: "game", Direct: []CModID{CModRPC, CModFusionStorage}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := plan.logicalOrder()
	for _, pair := range [][2]CModID{
		{CModDiscovery, CModSessionID}, {CModDiscovery, CModRPC},
		{CModRedisStorage, CModFusionStorage}, {CModMongoStorage, CModFusionStorage},
	} {
		if i := slices.Index(got, pair[0]); i < 0 || i >= slices.Index(got, pair[1]) {
			t.Fatalf("%s 应先于 %s 启动，实际 %v", pair[0], pair[1], got)
		}
	}
	if got := cmodTopology(plan.ordered, ServiceSelection{}); !slices.Equal(got, []string{"fusion-storage:game(scheduler=delay)"}) {
		t.Fatalf("内部组件 = %v", got)
	}
}

func TestStartLogsResolvedServicesAndCModsOnce(t *testing.T) {
	var output bytes.Buffer
	mod := &builtInCMod{spec: CModSpec{ID: "custom-runtime"}}
	service := testService{spec: Spec{Name: "game"}, mods: []CMod{mod}}
	app, err := New(
		Config{AppID: "startup-log-test", Log: LogConfig{Output: &output}},
		WithService(service),
	)
	if err != nil {
		t.Fatalf("new framework: %v", err)
	}
	t.Cleanup(func() { txlog.SetDefault(nil) })
	if err := app.Start(context.Background(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatalf("start framework: %v", err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Errorf("stop framework: %v", err)
		}
	})

	text := output.String()
	if !strings.Contains(text, `"message":"server started successfully"`) {
		t.Fatalf("startup log = %q, want explicit success message", text)
	}
	if !strings.Contains(text, `"services":"game"`) {
		t.Fatalf("startup log = %q, want resolved services", text)
	}
	if !strings.Contains(text, `"cmods":"custom-runtime"`) {
		t.Fatalf("startup log = %q, want resolved CMods", text)
	}
	if strings.Count(text, `"cmods":"custom-runtime"`) != 1 {
		t.Fatalf("startup log = %q, want CMods once", text)
	}
}

func TestRPCOnlyServiceDoesNotRequireStorageOrGeneratedData(t *testing.T) {
	service := testService{spec: Spec{Name: "rpc-only", Direct: []CModID{CModRPC}}}
	app, err := New(Config{AppID: "rpc-only-test"}, WithService(service))
	if err != nil {
		t.Fatalf("new framework: %v", err)
	}
	if err := app.Start(context.Background(), RunOptions{
		Services:  []string{"rpc-only"},
		RPCListen: "127.0.0.1:0",
	}); err != nil {
		t.Fatalf("start framework: %v", err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Errorf("stop framework: %v", err)
		}
	})
	if app.Context().Storage() != nil {
		t.Fatal("RPC-only service unexpectedly assembled storage")
	}
	if app.Context().HasCMod(CModRPC) || app.Context().RPC() != nil || app.runtime.instances[0].rpc == nil {
		t.Fatal("RPC 归属错误")
	}
}

func TestRedisCModRequiresStoresOnlyWhenSelected(t *testing.T) {
	service := testService{spec: Spec{Name: "redis-only", Direct: []CModID{CModRedisStorage}}}
	app, err := New(Config{AppID: "redis-only-test"}, WithService(service))
	if err != nil {
		t.Fatalf("new framework: %v", err)
	}
	err = app.Start(context.Background(), RunOptions{Services: []string{"redis-only"}})
	if err == nil || !strings.Contains(err.Error(), "redis stores are required") {
		t.Fatalf("start error = %v, want missing Redis stores", err)
	}
}

func (plan *assemblyPlan) logicalOrder() []CModID {
	var names []CModID
	for _, o := range plan.ordered {
		names = append(names, o.name)
	}
	return names
}
