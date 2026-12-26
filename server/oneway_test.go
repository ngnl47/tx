package server_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/server"
)

type oneWayFixture struct {
	initService
	CMods struct{ OneWay *cluster.OneWay }
}

func TestOneWayRequiresDirectGrant(t *testing.T) {
	project := server.Project{CMods: []cmod.Registration{cmod.Define(
		cmod.Spec{Name: "sender", Requires: []cmod.Requirement{cmod.Require("oneway")}},
		func(cmod.Unit) (*projectStart, error) {
			return &projectStart{run: func(cmod.Context) error { return errors.New("预检遗漏间接授权") }}, nil
		},
	)}}
	app, err := project.New(server.Config{AppID: "grant"}).Services(
		registration("caller", &oneWayFixture{}, cmod.Require("sender")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), server.RunOptions{Services: []string{"caller"}})
	if err == nil || !strings.Contains(err.Error(), "CMods.OneWay") || !strings.Contains(err.Error(), "直接依赖") {
		t.Fatalf("应在预检拒绝间接注入 %v", err)
	}
}

// 接收方缺少任一直接授权时，连资源预检都不应进入。
func TestOneWayReceiveRequiresDirectGrants(t *testing.T) {
	required := []string{"entity-host", "actor-runtime", "locator"}
	for _, missing := range required {
		t.Run(missing, func(t *testing.T) {
			deps := []cmod.Requirement{server.OneWayOptions{ReceiveActors: true}}
			for _, name := range required {
				if name != missing {
					deps = append(deps, cmod.Require(name))
				}
			}
			app, err := server.New(server.Config{AppID: "grant"}).Services(
				registration("receiver", &oneWayFixture{}, deps...),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(t.Context(), server.RunOptions{Services: []string{"receiver"}})
			if err == nil || !strings.Contains(err.Error(), "oneway") || !strings.Contains(err.Error(), missing) {
				t.Fatalf("缺少 %s 的接收声明未在装配时拒绝 %v", missing, err)
			}
		})
	}
}

func TestOneWaySenderRejectsUndersizedSlot(t *testing.T) {
	cfg := openUnaryNetwork(t).configFor("sender")
	cfg.Cluster.BufferBytes = 1 << 20
	cfg.Cluster.ConnectionsPerTarget = 8
	app, err := server.New(cfg).Services(
		registration("sender", &oneWayFixture{}, cmod.Require("oneway"), cmod.Require("discovery")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	err = app.Start(t.Context(), server.RunOptions{Services: []string{"sender"}})
	if err == nil || !strings.Contains(err.Error(), "slot budget") {
		t.Fatalf("仅发送 Tell 的实例须在公布前拒绝放不下整帧的额度，实际 %v", err)
	}
}

// 发送实例无定位、执行内核和接收端口。接收实例也可使用同一份单向投递能力，
// 但在 Init 中试发不能抢占其后才准备的接收资源。
func TestOneWayInstanceDelivery(t *testing.T) {
	net := openUnaryNetwork(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	const route = 150
	type arrival struct {
		from string
		uid  int64
		seq  int32
	}
	got := make(chan arrival, 4)
	var sourceID, targetID string
	source, target := new(oneWayFixture), new(oneWayFixture)
	source.run = func(c server.Context) error {
		sourceID = c.Instance().ID
		return nil
	}
	target.run = func(c server.Context) error {
		targetID = c.Instance().ID
		if err := target.CMods.OneWay.Tell(ctx, sourceID, 19, actor.Message{Route: route}); !errors.Is(err, lifecycle.ErrNotReady) {
			return errors.New("通信尚未准备就绪却接受了投递")
		}
		return c.CModActorRuntime().AddRouteHandler(route, func(r actor.Context) {
			got <- arrival{r.NID(), r.UID(), r.Seq()}
		}, actor.RouteOptions{Internal: true})
	}
	app, err := server.New(net.configFor("oneway")).Services(
		registration("source", source, cmod.Require("oneway"), cmod.Require("discovery")),
		nodeRegistration("target", target, cmod.Require("discovery")),
	).ConfigProvider(func(selection server.AssemblySelection) (server.Config, error) {
		cfg := net.configFor("oneway")
		if selection.HasService("source") {
			cfg.Cluster.RedisURL = "invalid"
		}
		return cfg, nil
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	if err := app.Start(ctx, server.RunOptions{Services: []string{"source", "target"}}); err != nil {
		t.Fatal(err)
	}
	sender := source.CMods.OneWay
	if _, err := sender.Gates().IsOnline(ctx, actor.Target{Kind: actor.User, ID: 19}); !errors.Is(err, lifecycle.ErrNotReady) {
		t.Fatalf("仅发送 Tell 不应取得 Gate 下行入口 %v", err)
	}
	for seq := int32(1); seq <= 4; seq++ {
		if err := sender.Tell(ctx, targetID, 19, actor.Message{Route: route, Seq: seq}); err != nil {
			t.Fatal(err)
		}
	}
	for seq := int32(1); seq <= 4; seq++ {
		select {
		case v := <-got:
			if v != (arrival{sourceID, 19, seq}) {
				t.Fatalf("第 %d 条收到 %+v", seq, v)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := app.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sender.Tell(ctx, targetID, 19, actor.Message{Route: route}); err == nil {
		t.Fatal("关闭后借出的发送器仍接纳消息")
	}
}

// Sched 同时承载实体和发送 Tell，不能据此推断它还需要接收 Actor 消息。
func TestOneWaySenderWithEntityHost(t *testing.T) {
	network := openUnaryNetwork(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	start := func(reg server.ServiceRegistration) *server.Server {
		t.Helper()
		app, err := server.New(network.configFor(reg.Spec.Name)).Services(reg).Build()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := app.Stop(context.Background()); err != nil {
				t.Error(err)
			}
		})
		if err := app.Start(ctx, server.RunOptions{Services: []string{reg.Spec.Name}}); err != nil {
			t.Fatal(err)
		}
		return app
	}
	const route = 151
	received := make(chan string, 1)
	game := &nodeFixture{init: func(runtime *actor.Runtime, _ server.Context) error {
		return runtime.AddRouteHandler(route, func(c actor.Context) {
			received <- c.NID()
		}, actor.RouteOptions{Internal: true})
	}}
	start(nodeRegistration("game", game, cmod.Require("discovery")))

	// Game 已经准备好监听。之后启动的 Sched 连监听配置都不能读取。
	t.Setenv("TX_CLUSTER_CONFIG", t.TempDir()+"/missing.toml")
	sched := &nodeFixture{}
	app := start(registration("sched", sched, cmod.Require("discovery"), cmod.Require("locator"),
		cmod.Require("entity-host"), cmod.Require("actor-runtime"), cmod.Require("oneway")))
	id, gameID := sched.CMods.ActorRuntime.ID(), game.CMods.ActorRuntime.ID()
	observer, err := txetcd.New(ctx, txetcd.Config{Endpoints: network.config.Endpoints})
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	directory := func() *discovery.ServiceDirectory {
		t.Helper()
		d, err := discovery.ReadDirectory(ctx, observer, network.config.DirectoryPrefix)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	before := directory()
	if item, ok := before.LookupInstance(id); !ok || !item.EntityHost || item.Status != discovery.StatusRunning || item.State != cluster.Work.String() {
		t.Fatalf("Sched 未公布实体承载资格 %+v", item)
	}
	if members, err := before.Members(cluster.Node); err != nil || len(members) != 1 || members[0].ID != gameID {
		t.Fatalf("只有 Game 应具备接收端点 %+v %v", members, err)
	}
	if created, err := sched.CMods.EntityHost.BindLocal(ctx, 19); !created || err != nil {
		t.Fatalf("Sched 公布后不能建立归属 %t %v", created, err)
	}
	if err := sched.CMods.OneWay.Tell(ctx, gameID, 19, actor.Message{Route: route}); err != nil {
		t.Fatal(err)
	}
	if got := actorSignal(t, received); got != id {
		t.Fatalf("Game 收到 Tell 的来源 %q，期望 %q", got, id)
	}
	if err := app.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if confirmed, err := network.Confirmed(ctx, id); err != nil || !confirmed {
		t.Fatalf("缺少 Sched 正常退出证明 %t %v", confirmed, err)
	}
	after := directory()
	if _, ok := after.LookupInstance(id); ok {
		t.Fatal("Sched 排水后仍有登记")
	}
	if _, ok := after.LookupInstance(gameID); !ok {
		t.Fatal("Sched 排水误撤了 Game 的登记")
	}
}
