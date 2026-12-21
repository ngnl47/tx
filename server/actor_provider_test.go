package server_test

import (
	"cmp"
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/actor/call"
	"github.com/ngnl47/tx/modules/actor/lifecycle"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
	"github.com/ngnl47/tx/tracing"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// 组合部署不能让调用方的能力穿过接收边界。用同一方法核对直投、Mesh、内部投递和 Gate 上行。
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
	network := openNetwork(t)
	const uid, local, route = 2, 3, 101
	deadline, _ := ctx.Deadline()
	var source, target txruntime.Provider
	var entities *lifecycle.Entities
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

	game := &nodeFixture{init: func(_ *actor.Node, c server.Context) error {
		source = c.Runtime()
		return nil
	}}
	pvp := &nodeFixture{init: func(n *actor.Node, c server.Context) error {
		target = c.Runtime()
		e, err := lifecycle.New(n, "room", 4, func(ctx context.Context, id int64) error {
			if id == local {
				checkCall(ctx, "本地冷授权")
			} else {
				checkCall(ctx, "Mesh 冷授权")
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
		// 在实体核验前检查 Mesh 方法入口，避免后续冷授权再次绑定掩盖漏接线。
		desc := nativeEchoDesc
		desc.Methods = slices.Clone(desc.Methods)
		echo := desc.Methods[0].Handler
		desc.Methods[0].Handler = func(s any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			checkCall(ctx, "Mesh 方法入口")
			return echo(s, ctx, decode, interceptor)
		}
		return n.RegisterService(&desc, &nativeEchoService{entities: e, uid: uid, calls: new(atomic.Int32)})
	}}
	procedure, err := server.NewCModProcedureBuilder().WriteBack(&sharedDrainWriteBack{}).Build()
	if err != nil {
		t.Fatal(err)
	}
	app, err := server.New(server.Config{AppID: "actor-provider", Cluster: network.config}).Services(
		nodeRegistration("game", game), nodeRegistration("pvp", pvp, procedure),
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

	from, to := game.CMods.Node, pvp.CMods.Node
	ctx = txruntime.Bind(ctx, source)
	if err = to.BindLocal(ctx, uid); err != nil {
		t.Fatal(err)
	}
	client, err := from.MeshClient("direct://" + to.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Call(ctx, "test.Actor", "Echo", wrapperspb.Bytes([]byte("mesh")), new(wrapperspb.BytesValue)); err != nil {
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

	if err = a.Deliver(uid, actor.Message{Route: route}); err != nil || actorSignal(t, seen) != to.ID() {
		t.Fatal("本地 Tell 来源错误", err)
	}
	waitTellTarget(t, ctx, from, to)
	if err = from.Deliver(ctx, to.ID(), uid, actor.Message{Route: route}); err != nil || actorSignal(t, seen) != from.ID() {
		t.Fatal("跨 Node Tell 来源错误", err)
	}
	wire := nativeGateClient(t, ctx, "gate", uid, network)
	sendNativeFrame(t, wire, route, nil)
	if actorSignal(t, seen) != "gate" {
		t.Fatal("Gate 入口来源错误")
	}
}
