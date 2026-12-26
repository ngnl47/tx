package server_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/actor/location"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/server"
	"github.com/redis/go-redis/v9"
)

// 仅声明定位时不读取监听文件，也不要求配置发现目录。
func TestLocatorWithoutCommunication(t *testing.T) {
	t.Setenv("TX_CLUSTER_CONFIG", t.TempDir()+"/missing.toml")
	cfg := testClusterConfig(t)
	cfg.BufferBytes, cfg.Endpoints = 0, nil
	svc := &struct {
		initService
		CMods struct{ Locator *cluster.Locations }
	}{}
	svc.run = func(runtime server.Context) error {
		denied(t, "oneway", func() { runtime.CModOneWay() })
		denied(t, "discovery", func() { runtime.CModDiscovery() })
		return nil
	}
	app, err := server.New(server.Config{AppID: "isolated", Cluster: cfg}).Services(
		registration("caller", svc, cmod.Require("locator")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer app.Stop(context.Background())
	if err := app.Start(ctx, server.RunOptions{Services: []string{"caller"}}); err != nil {
		t.Fatal(err)
	}
	loc := svc.CMods.Locator
	if _, ok := loc.Locator.(interface{ Close() error }); ok {
		t.Fatal("定位视图泄漏关闭权")
	}
	if _, ok := any(loc).(interface {
		ConfirmExit(context.Context, string) error
	}); ok {
		t.Fatal("调用方不能代宿主签发正常退出证明")
	}
	if got, err := loc.BindNodeIfAbsent(ctx, 101, "game", "new"); err != nil || got != "new" {
		t.Fatalf("首次绑定返回 %q %v", got, err)
	}
	if err := loc.UnbindNode(ctx, 101, "game", "old"); err != nil {
		t.Fatal(err)
	}
	if got, err := loc.LocateNode(ctx, 101, "game"); err != nil || got != "new" {
		t.Fatalf("迟到清理影响新归属 %q %v", got, err)
	}
	if err := app.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := loc.LocateNode(ctx, 101, "game"); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("定位资源未随实例释放 %v", err)
	}
}

// Game 未登记 Kind 仍能承载归属。调用方具备本地 Actor、Unary、发现和定位，
// 但没有接纳集群实体归属的入口，不能被分配实体或签发退出证明。
func TestLocatorAndDiscoveryWithoutNode(t *testing.T) {
	network := openUnaryNetwork(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	caller := &struct {
		initService
		CMods struct {
			ActorRuntime *actor.Runtime
			Locator      *cluster.Locations
			Discovery    location.Discovery
		}
	}{}
	var localKind *actor.Kind
	caller.run = func(server.Context) error {
		var err error
		localKind, err = caller.CMods.ActorRuntime.RegisterActorKind("local", 1, nil)
		return err
	}
	var gameContext server.Context
	game := &nodeFixture{init: func(_ *actor.Runtime, runtime server.Context) error {
		gameContext = runtime
		return nil
	}}
	app, err := server.New(network.configFor("caller")).Services(
		registration("caller", caller, cmod.Require("discovery"), cmod.Require("locator"),
			cmod.Require("actor-runtime"), cmod.Require("rpc")),
		nodeRegistration("game", game, cmod.Require("discovery")),
	).ConfigProvider(func(selection server.AssemblySelection) (server.Config, error) {
		cfg := network.configFor("caller")
		if selection.HasService("caller") {
			cfg.Cluster.BufferBytes, cfg.Cluster.Endpoints = 0, nil
		}
		return cfg, nil
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	if err := app.Start(ctx, server.RunOptions{Services: []string{"caller", "game"}}); err != nil {
		t.Fatal(err)
	}
	id := game.CMods.ActorRuntime.ID()
	record, ok := gameContext.CModDiscovery().LookupInstance(id)
	local := gameContext.Instance()
	if !ok || !record.EntityHost || local.ID != id || !local.EntityHost || local.State != record.State || local.Status != discovery.StatusRunning {
		t.Fatalf("宿主快照与登记不一致，本机 %+v，目录 %+v", local, record)
	}
	if _, fresh, err := localKind.Activate(ctx, 12); err != nil || !fresh {
		t.Fatalf("本地 Actor 激活失败 %t %v", fresh, err)
	}
	callerID := caller.CMods.ActorRuntime.ID()
	if item, ok := gameContext.CModDiscovery().LookupInstance(callerID); !ok || item.Endpoint == "" || item.EntityHost {
		t.Fatalf("本地执行与普通 Unary 不应自动公布实体承载资格 %+v", item)
	}
	authority := caller.CMods.Locator.Authority(caller.CMods.Discovery)
	if got, err := authority.Resolve(ctx, 11, "game", true); err != nil || got != game.CMods.ActorRuntime.ID() {
		t.Fatalf("首次定位 %q %v", got, err)
	}
	if _, err := authority.Resolve(ctx, 12, "caller", true); !errors.Is(err, cluster.ErrNotFoundEndpoint) {
		t.Fatalf("本地 Actor 不应取得集群归属 %v", err)
	}
	if err := app.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if current := gameContext.Instance(); current.ID != id || current.Status != discovery.StatusDraining {
		t.Fatalf("撤租后的本地身份或排水状态丢失 %+v", current)
	}
	if ok, err := network.Confirmed(ctx, callerID); callerID == "" || ok || err != nil {
		t.Fatalf("非宿主 %q 退出证明 %v %v", callerID, ok, err)
	}
}

func TestLocatorRequiresDirectGrant(t *testing.T) {
	svc := &struct {
		initService
		CMods struct{ Locator *cluster.Locations }
	}{}
	app, err := server.New(server.Config{AppID: "grant"}).Services(
		registration("caller", svc, cmod.Require("entity-host")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), server.RunOptions{Services: []string{"caller"}})
	if err == nil || !strings.Contains(err.Error(), "CMods.Locator") || !strings.Contains(err.Error(), "直接依赖") {
		t.Fatalf("应在预检拒绝间接注入 %v", err)
	}
}
