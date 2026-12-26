package server_test

import (
	"cmp"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/actor/call"
	"github.com/ngnl47/tx/modules/actor/lifecycle"
	"github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
	"github.com/ngnl47/tx/tracing"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// 组合部署不能让调用方的能力穿过接收边界。用同一方法核对直投、Unary、内部投递和 Gate 上行。
func TestActorInstanceProvider(t *testing.T) {
	tp := sdk.NewTracerProvider()
	tracing.SetProvider(tp, nil)
	t.Cleanup(func() {
		tracing.SetProvider(nil, nil)
		_ = tp.Shutdown(context.Background())
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ctx, span := tracing.Root(ctx, "source")
	defer span.End()
	network := openUnaryNetwork(t)
	const uid, local, route = 2, 3, 101
	deadline, _ := ctx.Deadline()
	var source, target txruntime.Provider
	var entities *lifecycle.Entities
	var client rpc.Client
	seen := make(chan string, 3)

	check := func(ctx context.Context, stage string) bool {
		t.Helper()
		if txruntime.ProviderFrom(ctx) != target {
			t.Errorf("%s 未绑定目标实例", stage)
			return false
		}
		return true
	}
	checkCall := func(ctx context.Context, stage string) bool {
		t.Helper()
		if _, ok := ctx.Deadline(); !ok || trace.SpanContextFromContext(ctx).TraceID() != span.SpanContext().TraceID() {
			t.Errorf("%s 丢失期限或 Trace", stage)
		}
		return check(ctx, stage)
	}
	handle := func(c actor.Context, input any) ([]byte, error) {
		ctx := c.Context()
		if input == nil {
			check(ctx, "单向消息执行")
			seen <- cmp.Or(c.GID(), c.NID())
			return nil, nil
		}
		want := call.Cluster
		if c.Actor().ID() == local {
			want = call.Client
			if d, _ := ctx.Deadline(); d != deadline {
				t.Error("本地 Call 替换了原期限")
			}
		}
		if err := call.RequireSource(ctx, want); err != nil {
			return nil, err
		}
		if !checkCall(ctx, "Call 执行") {
			return nil, nil
		}
		// 只有目标实例启用 Procedure。沿业务入口取执行器，验证事务上下文仍属于接收方。
		return nil, txruntime.Call(ctx, drainProcedure{func(tx *txn.Tx) error {
			checkCall(tx.Context(), "事务")
			if current, ok := txn.FromContext(tx.Context()); !ok || current != tx {
				t.Error("事务关联丢失")
			}
			return nil
		}})
	}

	game := &nodeFixture{init: func(_ *actor.Runtime, c server.Context) error {
		source = c.Runtime()
		client = c.CModRPCClient()
		return nil
	}}
	pvp := &nodeFixture{init: func(n *actor.Runtime, c server.Context) error {
		target = c.Runtime()
		e, err := lifecycle.New(n, "room", 4, func(ctx context.Context, id int64) error {
			if id == local {
				checkCall(ctx, "本地冷授权")
			} else {
				checkCall(ctx, "Unary 冷授权")
			}
			return nil
		})
		if err != nil {
			return err
		}
		entities = e
		if err := e.Kind().AddMethod(route, handle); err != nil {
			return err
		}
		if err := e.Kind().Expose(route, actor.Route{RouteOptions: actor.RouteOptions{Stateful: true}, Handler: func(c actor.Context) {
			check(c.Context(), "路由准入")
			if err := c.Next(); err != nil {
				t.Error(err)
			}
		}}); err != nil {
			return err
		}
		// 核验拦截器交给业务方法的上下文，避免冷激活再次绑定掩盖漏接线。
		return (&nativeEchoService{entities: e, uid: uid, calls: new(atomic.Int32),
			entered: func(ctx context.Context) { checkCall(ctx, "Unary 方法入口") },
		}).register(c.CModRPC())
	}}
	procedure, err := server.NewCModProcedureBuilder().WriteBack(&sharedDrainWriteBack{}).Build()
	if err != nil {
		t.Fatal(err)
	}
	app, err := server.New(network.configFor("actor-provider")).Services(
		nodeRegistration("game", game, cmod.Require("rpc-client")), nodeRegistration("pvp", pvp, procedure, cmod.Require("rpc"), cmod.Require("discovery")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(ctx, server.RunOptions{Services: []string{"pvp", "game"}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if source == nil || target == nil || source == target {
		t.Fatal("来源与目标实例未独立装配")
	}

	outbound, targetID := game.CMods.OneWay, pvp.CMods.ActorRuntime.ID()
	ctx = txruntime.Bind(ctx, source)
	if _, err = pvp.CMods.EntityHost.BindLocal(ctx, uid); err != nil {
		t.Fatal(err)
	}
	if err := client.Target(targetID).Invoke(ctx, "/test.Actor/Echo", wrapperspb.Bytes([]byte("unary")), new(wrapperspb.BytesValue)); err != nil {
		t.Fatal(err)
	}
	a, _, err := entities.Activate(ctx, local)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = call.Do(call.WithSource(ctx, call.Client), a, call.Request{UID: uid, Route: route, Input: []byte("direct")}); err != nil {
		t.Fatal(err)
	}
	if txruntime.ProviderFrom(ctx) != source {
		t.Fatal("本地调用污染发起者的 Provider")
	}

	if err = a.Deliver(uid, actor.Message{Route: route}); err != nil || actorSignal(t, seen) != targetID {
		t.Fatal("本地 Tell 来源错误", err)
	}
	waitTellTarget(t, ctx, outbound, targetID)
	if err = outbound.Tell(ctx, targetID, uid, actor.Message{Route: route}); err != nil || actorSignal(t, seen) != game.CMods.ActorRuntime.ID() {
		t.Fatal("跨实例 Tell 来源错误", err)
	}
	wire := nativeGateClient(t, ctx, "gate", uid, network)
	sendNativeFrame(t, wire, route, nil)
	if actorSignal(t, seen) != wire.id {
		t.Fatal("Gate 入口来源错误")
	}
}
