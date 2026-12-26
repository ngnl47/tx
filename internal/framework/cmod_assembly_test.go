package framework

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/assembly"
)

type assemblyService struct {
	spec  Spec
	mods  []CMod
	err   error
	calls int
	bound Context
}

func (s *assemblyService) Spec() Spec {
	if s.calls == 0 {
		return Spec{Name: s.spec.Name}
	}
	return s.spec
}

func (s *assemblyService) Assemble(context.Context, *assembly.Batch) ([]CMod, error) {
	s.calls++
	return fixtureOwners(s.spec, s.mods), s.err
}

func (s *assemblyService) BindResources(c Context) {
	s.bound = &serviceContext{runtime: c.(*serviceContext).runtime, service: s.spec.Name}
}
func (s *assemblyService) Init(Context) error { return nil }

type assemblyOwner struct {
	start func() error
}

func (o *assemblyOwner) Start(component.Context) error { return o.start() }

func TestSelectedServicesBindBeforeSharedOwnerStarts(t *testing.T) {
	game := &assemblyService{spec: Spec{Name: "game", Direct: []CModID{"shared"}}}
	world := &assemblyService{spec: Spec{Name: "world"}}
	other := &assemblyService{spec: Spec{Name: "other"}, err: errors.New("不应装配未选服务")}
	starts := 0
	shared := RegisterOwner(CModSpec{ID: "shared"}, &assemblyOwner{start: func() error {
		starts++
		for _, service := range []*assemblyService{game, world} {
			if service.bound == nil {
				return errors.New("所有者启动前未绑定服务")
			}
			if service.bound.RuntimeAccess().(*runtimeAccess).service != service.spec.Name {
				return errors.New("绑定到了其他服务")
			}
			if service.bound.HasCMod("shared") != (service == game) {
				return errors.New("授权未按实例冻结")
			}
		}
		return nil
	}})
	game.mods = []CMod{shared}
	world.mods = []CMod{shared}
	app, err := New(Config{AppID: "assembly"},
		WithService(game, world, other),
		WithCModConfigProvider(func(selection AssemblySelection) (Config, error) {
			if !slices.Equal(selection.CModIDs(), []CModID{"shared"}) {
				return Config{}, errors.New("共享所有者未正确登记")
			}
			game.spec.Direct[0] = "late"
			return Config{AppID: "assembly"}, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), RunOptions{Services: []string{"world", "game"}}); err != nil {
		t.Fatal(err)
	}
	if err := app.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if starts != 1 || game.calls != 1 || world.calls != 1 || other.calls != 0 || other.bound != nil {
		t.Fatalf("装配次数 game=%d world=%d other=%d，共享所有者启动次数 %d", game.calls, world.calls, other.calls, starts)
	}
}

func TestAssemblyRejectsConflictsAndMissingDirectCapabilities(t *testing.T) {
	first := &builtInCMod{spec: CModSpec{ID: "one"}}
	second := &builtInCMod{spec: CModSpec{ID: "one"}}
	invalid := &builtInCMod{spec: CModSpec{ID: "two", Components: []ComponentSpec{
		{Role: "cache", Name: "a"}, {Role: "cache", Name: "b"},
	}}}
	var empty *builtInCMod
	for _, tt := range []struct {
		name   string
		mods   []CMod
		direct []CModID
		want   string
	}{
		{"同名不同所有者", []CMod{second}, nil, "duplicate CMod"},
		{"本地重复", []CMod{first, first}, nil, "duplicate CMod"},
		{"跨实例借权", nil, []CModID{"one"}, "one"},
		{"缺失依赖", nil, []CModID{"missing"}, "missing"},
		{"无效所有者", []CMod{empty}, nil, "nil"},
		{"内部职责重复", []CMod{invalid}, nil, "duplicate component role"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := (&Server{}).assemble(t.Context(), RunOptions{}, []Service{
				&assemblyService{spec: Spec{Name: "first"}, mods: []CMod{first}},
				&assemblyService{spec: Spec{Name: "second", Direct: tt.direct}, mods: tt.mods},
			})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("装配错误 = %v，期望包含 %q", err, tt.want)
			}
		})
	}
}

func TestAssemblyFailurePrecedesConfigurationAndBinding(t *testing.T) {
	want := errors.New("装配失败")
	service := &assemblyService{spec: Spec{Name: "game"}, err: want}
	app, err := New(Config{AppID: "assembly-error"}, WithService(service), WithCModConfigProvider(func(AssemblySelection) (Config, error) {
		t.Fatal("装配失败后仍加载配置")
		return Config{}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"game"}})
	if !errors.Is(err, want) || service.calls != 1 || service.bound != nil {
		t.Fatalf("装配失败时序异常，错误 %v，装配次数 %d", err, service.calls)
	}
}

// fixtureOwners 补齐底层夹具所需的物理所有者。正式声明由 server 的装配图解析。
func fixtureOwners(spec Spec, mods []CMod) []CMod {
	selected := make(map[CModID]bool)
	var include func(CModID)
	include = func(id CModID) {
		if selected[id] {
			return
		}
		selected[id] = true
		for _, req := range BuiltinSpec(id).Requires {
			include(CModID(req.CModName()))
		}
	}
	for _, id := range spec.Direct {
		include(id)
	}
	for _, mod := range mods {
		if proc, ok := mod.(*procedureCMod); ok && proc.writeBack == nil {
			include(CModFusionStorage)
		}
	}
	var result []CMod
	for _, id := range []CModID{CModRedisStorage, CModMongoStorage, CModFusionStorage, CModDiscovery, CModRPC, CModRPCClient, CModSessionID} {
		if selected[id] {
			result = append(result, Borrow(id, nil, nil))
		}
	}
	for _, mod := range mods {
		if proc, ok := mod.(*procedureCMod); ok {
			mod = Borrow(CModProcedure, proc, nil)
		}
		result = append(result, mod)
	}
	return result
}
