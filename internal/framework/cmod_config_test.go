package framework

import (
	"errors"
	"slices"
	"testing"
)

func TestCModConfigProviderReceivesOnlySelectedOwners(t *testing.T) {
	var selected AssemblySelection
	stop := errors.New("配置预检结束")
	app, err := New(Config{AppID: "cmod-config-test"},
		WithCModConfigProvider(func(selection AssemblySelection) (Config, error) {
			selected = selection
			return Config{}, stop
		}),
		WithService(testService{spec: Spec{Name: "login", Direct: []CModID{CModSessionID}}},
			testService{spec: Spec{Name: "game", Direct: []CModID{CModFusionStorage}}}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if selected.CModIDs() != nil || selected.ServiceNames() != nil {
		t.Fatalf("启动前已调用配置转换器 %v", selected)
	}
	if err := app.Start(t.Context(), RunOptions{Services: []string{"login"}}); !errors.Is(err, stop) {
		t.Fatalf("配置预检错误 = %v", err)
	}
	if want := []CModID{CModDiscovery, CModSessionID}; !slices.Equal(selected.CModIDs(), want) {
		t.Fatalf("能力集合 = %v，期望 %v", selected.CModIDs(), want)
	}
	if !slices.Equal(selected.ServiceNames(), []string{"login"}) {
		t.Fatalf("服务集合 = %v", selected.ServiceNames())
	}
}

func TestCModSelectionOwnsItsIDList(t *testing.T) {
	ids := []CModID{"redis-storage", "rpc"}
	selection := newCModSelection(ids...)
	ids[0] = "mutated"
	got := selection.IDs()
	got[1] = "mutated"
	if !selection.Has("redis-storage") || !selection.Has("rpc") {
		t.Fatalf("selection was mutated: %v", selection.IDs())
	}
}
