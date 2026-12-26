package server

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	storageconfig "github.com/ngnl47/tx/storage/config"
)

type declaredService struct{}

func (*declaredService) Init(context.Context) error { return nil }

type declaredModule struct{ start func() error }

func (m *declaredModule) Start(cmod.Context) error { return m.start() }

func TestDeclaredBeforePhysicalRPC(t *testing.T) {
	early := errors.New("项目模组先启动")
	def := cmod.Define(cmod.Spec{Name: "early", Before: []string{"rpc"}}, func(cmod.Unit) (*declaredModule, error) {
		return &declaredModule{start: func() error { return early }}, nil
	})
	for _, services := range [][]string{{"gate"}, {"notify", "gate"}} {
		app, err := (Project{CMods: []cmod.Registration{def}}).New(Config{AppID: "order"}).Services(
			ServiceRegistration{Spec: ServiceSpec{Name: "notify", Requires: []cmod.Requirement{cmod.Require("rpc")}}, Instance: &declaredService{}},
			ServiceRegistration{
				Spec: ServiceSpec{Name: "gate", Requires: []cmod.Requirement{cmod.Require("rpc"), cmod.Require("early")}}, Instance: &declaredService{},
			}).Build()
		if err != nil {
			t.Fatal(err)
		}
		// Before 只约束本实例。notify 可先打开自己的监听，不受 gate 的启动钩子约束。
		opts := RunOptions{Services: services, ServiceEndpoints: map[string]map[string]string{
			"gate": {"rpc": "invalid address"},
		}}
		if err := app.Start(t.Context(), opts); !errors.Is(err, early) {
			t.Fatalf("%v Before 未先于 gate 自身的 RPC 监听执行 %v", services, err)
		}
	}
}

func TestDeclaredProcedureStorageSelection(t *testing.T) {
	wb, err := NewCModProcedureBuilder().WriteBack(&procedureWriteBackFake{events: &procedureEvents{}}).Build()
	if err != nil {
		t.Fatal(err)
	}
	def := cmod.Define(cmod.Spec{Name: "consumer", Requires: []cmod.Requirement{wb}}, func(cmod.Unit) (*declaredModule, error) {
		return &declaredModule{}, nil
	})
	procedure := cmod.Require("procedure")
	mongo := cmod.Require("mongo-storage")
	for _, tc := range []struct {
		name               string
		requires, defaults []cmod.Requirement
		want               []CModID
	}{
		{"同步事务", []cmod.Requirement{procedure}, nil, []CModID{CModRedisStorage, CModMongoStorage, CModFusionStorage, CModProcedure}},
		{"缺省不启用", []cmod.Requirement{mongo}, []cmod.Requirement{wb}, []CModID{CModMongoStorage}},
		{"独立写回", []cmod.Requirement{procedure}, []cmod.Requirement{wb}, []CModID{CModProcedure}},
		{"晚选存储", []cmod.Requirement{wb, mongo}, nil, []CModID{CModMongoStorage, CModProcedure}},
		{"来自模组", []cmod.Requirement{cmod.Require("consumer"), mongo}, nil, []CModID{CModMongoStorage, CModProcedure, "consumer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selected := errors.New("已取得最终选择")
			project := Project{CMods: []cmod.Registration{def}}
			app, err := project.New(Config{AppID: "writeback"}).Services(ServiceRegistration{
				Spec:     ServiceSpec{Name: "game", Requires: tc.requires, Defaults: tc.defaults},
				Instance: &declaredService{},
			}).ConfigProvider(func(s AssemblySelection) (Config, error) {
				if !slices.Equal(s.CModIDs(), tc.want) || s.HasCMod("consumer") != slices.Contains(tc.want, "consumer") {
					t.Fatalf("启动顺序 %v，期望 %v", s.CModIDs(), tc.want)
				}
				return Config{}, selected
			}).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err := app.Start(t.Context(), RunOptions{Services: []string{"game"}}); !errors.Is(err, selected) {
				t.Fatal(err)
			}
		})
	}
}

// 实例 A 先启 RPC，实例 B 先启 Mongo。两个实例的局部顺序不构成依赖环。
func TestLocalStorageOrderingAroundInstanceRPC(t *testing.T) {
	definition := func(name, requires, before string) cmod.Registration {
		return cmod.Define(cmod.Spec{
			Name: name, Requires: []cmod.Requirement{cmod.Require(requires)}, Before: []string{before},
		}, func(cmod.Unit) (*declaredModule, error) { return &declaredModule{}, nil })
	}
	project := Project{CMods: []cmod.Registration{
		definition("left", "rpc", "mongo-storage"),
		definition("right", "mongo-storage", "rpc"),
	}}
	converted := errors.New("配置已分开")
	app, err := project.New(Config{AppID: "shared"}).Services(
		ServiceRegistration{Spec: ServiceSpec{Name: "a", Requires: []cmod.Requirement{cmod.Require("left"), cmod.Require("mongo-storage")}}, Instance: &declaredService{}},
		ServiceRegistration{Spec: ServiceSpec{Name: "b", Requires: []cmod.Requirement{cmod.Require("right"), cmod.Require("rpc")}}, Instance: &declaredService{}},
	).ConfigProvider(func(s AssemblySelection) (Config, error) {
		if s.HasService("a") {
			return Config{AppID: "shared"}, nil
		}
		return Config{}, converted
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"a", "b"}})
	if !errors.Is(err, converted) {
		t.Fatalf("实例内的顺序被误判为跨服务冲突 %v", err)
	}
}

func TestDeclaredPreflightAcrossServices(t *testing.T) {
	starts := 0
	def := cmod.Define(cmod.Spec{Name: "local"}, func(cmod.Unit) (*declaredModule, error) {
		return &declaredModule{start: func() error { starts++; return nil }}, nil
	})
	consumer := new(struct {
		declaredService
		CMods struct{ Missing func() }
	})
	app, err := (Project{CMods: []cmod.Registration{def}}).New(Config{AppID: "batch"}).Services(
		ServiceRegistration{Spec: ServiceSpec{Name: "first", Requires: []cmod.Requirement{cmod.Require("local")}}, Instance: &declaredService{}},
		ServiceRegistration{Spec: ServiceSpec{Name: "second"}, Instance: consumer},
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"first", "second"}})
	if err == nil || !strings.Contains(err.Error(), "second[1].CMods.Missing") || starts != 0 {
		t.Fatalf("错误 %v，已启动 %d", err, starts)
	}
}

type moduleConsumerService struct{}

func (*moduleConsumerService) Init(ctx context.Context) error {
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	ServiceContext(child).CModRedisStorage()
	return nil
}

type moduleWriteBack struct{ *procedureWriteBackFake }

func (w *moduleWriteBack) Start(ctx CModProcedureContext) error {
	if ctx.Storage() == nil {
		return errors.New("模组直接声明的 Redis 未交付写回组件")
	}
	return w.procedureWriteBackFake.Start(ctx)
}

// 项目模组同时取得事务与存储。宿主服务只取得项目模组，不能反向借到存储。
func TestDeclaredModuleWriteBackStorage(t *testing.T) {
	uri := os.Getenv("TX_ST2_REDIS_URI")
	if uri == "" {
		t.Skip("需要专用 Redis")
	}
	wb, err := NewCModProcedureBuilder().WriteBack(&moduleWriteBack{&procedureWriteBackFake{events: &procedureEvents{}}}).Build()
	if err != nil {
		t.Fatal(err)
	}
	def := cmod.Define(cmod.Spec{Name: "consumer", Requires: []cmod.Requirement{wb, cmod.Require("redis-storage")}}, func(cmod.Unit) (*declaredModule, error) {
		return &declaredModule{start: func() error { return nil }}, nil
	})
	cfg := Config{AppID: "writeback"}
	cfg.Runtime.Health = HealthConfig{Interval: time.Hour, Timeout: time.Second}
	cfg.Storage.Redis = storageconfig.NewRedisConfig(map[string]string{"main": uri})
	app, err := (Project{CMods: []cmod.Registration{def}}).New(cfg).Services(ServiceRegistration{
		Spec: ServiceSpec{Name: "game", Requires: []cmod.Requirement{cmod.Require("consumer")}}, Instance: &moduleConsumerService{},
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"game"}})
	if err == nil || !strings.Contains(err.Error(), `service "game" requested CMod "redis-storage"`) {
		t.Fatalf("写回应能使用 Redis，但服务自身必须被拒绝，实际错误 %v", err)
	}
}
