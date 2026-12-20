package server_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/link"
	native "github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/metrics"
	node "github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/actor/call"
	"github.com/ngnl47/tx/modules/actor/lifecycle"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/server"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type actorFixture struct {
	*native.Node
	network *testNetwork
}

func actorNode(t testing.TB, verify func(context.Context, int64) error, handle node.Handler) (*actorFixture, *lifecycle.Entities) {
	t.Helper()
	r := openNetwork(t)
	n := native.New(native.Options{ID: "actor-test", Name: "test", Address: "127.0.0.1:0", Registry: core.Registry(r.Resources), Locator: core.Locator(r.Resources), Codec: core.Codec(r.Resources)})
	if verify == nil {
		verify = func(context.Context, int64) error { return nil }
	}
	e, err := lifecycle.New(n.View(), "role", 2, verify)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Kind().AddMethod(1, handle); err != nil {
		t.Fatal(err)
	}
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close(); n.Destroy() })
	return &actorFixture{n, r}, e
}

func actorSignal[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("等待 Actor 信号超时")
	}
	var zero T
	return zero
}

func TestActorHostAdmission(t *testing.T) {
	var checks, cold atomic.Int32
	verifying, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n, e := actorNode(t, func(_ context.Context, id int64) error {
		switch id {
		case 4:
			cold.Add(1)
		case 1:
			return cluster.ErrNotFoundEndpoint
		case 2:
			cancel()
		case 3:
			if checks.Add(1) == 1 {
				close(verifying)
				<-resume
			}
		}
		return nil
	}, func(node.Context, any) ([]byte, error) { return nil, nil })
	if a, fresh, err := e.Activate(t.Context(), 1); a != nil || fresh || !errors.Is(err, cluster.ErrNotFoundEndpoint) {
		t.Fatal("错误宿主被接纳", err)
	}
	if _, err := e.Lookup(t.Context(), 1); !errors.Is(err, cluster.ErrNotFoundEndpoint) {
		t.Fatal("错误宿主伪装为缺失", err)
	}
	if _, err := e.Lookup(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Fatal("核验期间取消伪装为缺失", err)
	}
	if a, err := e.Lookup(t.Context(), 4); a != nil || err != nil {
		t.Fatal("确认缺失时意外激活", a, err)
	}
	found := make(chan *node.Actor, 1)
	go func() {
		a, err := e.Lookup(t.Context(), 3)
		if err != nil {
			t.Error(err)
		}
		found <- a
	}()
	actorSignal(t, verifying)
	a, created, err := e.Activate(t.Context(), 3)
	if err != nil || !created {
		t.Fatal("并发冷建失败", err)
	}
	release()
	if actorSignal(t, found) != a {
		t.Fatal("宿主核验后未复查已经激活的实例")
	}
	// Node 先订阅再登记。等共享 Watch 看到 Work，保证 Gate 的首份快照包含目标。
	nid := n.View().ID()
	reg := core.Registry(n.network.Resources)
	watch, err := reg.Watch(t.Context(), cluster.Node)
	if err != nil {
		t.Fatal(err)
	}
	timeout := time.AfterFunc(3*time.Second, func() { _ = watch.Stop() })
	defer timeout.Stop()
	defer watch.Stop()
	for {
		members, err := watch.Next()
		if err != nil {
			t.Fatal("未观察到 Node 就绪", err)
		}
		if len(members) == 1 && members[0].ID == nid && members[0].State == cluster.Work.String() {
			break
		}
	}

	// 从真实 Gate 控制连接切换状态，服务视图不提供管理权限。
	peers, err := link.OpenNodes(t.Context(), reg, core.Locator(n.network.Resources), link.ClientOptions(drpc.Gate, "gate", false), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peers.Close()
	if err = peers.SetState(t.Context(), nid, cluster.Busy); err != nil {
		t.Fatal(err)
	}
	if hot, fresh, err := e.Activate(t.Context(), 3); err != nil || fresh || hot != a || checks.Load() != 2 {
		t.Fatal("热访问重复核验或激活", err)
	}
	if _, _, err = e.Activate(t.Context(), 4); !errors.Is(err, node.ErrNodeBusy) {
		t.Fatal("Busy 仍允许冷建", err)
	}
	if _, err = e.Lookup(t.Context(), 4); !errors.Is(err, node.ErrNodeBusy) || cold.Load() != 1 {
		t.Errorf("Busy 的本地未命中不能查宿主或解释为业务缺失，核验次数 %d，错误 %v", cold.Load(), err)
	}
	n.Close()
	if _, err = e.Lookup(t.Context(), 3); !errors.Is(err, node.ErrNodeShutdown) {
		t.Fatal("关闭后误报缺失", err)
	}
}

// 首条消息阻塞消费者。等待方已进入结果选择时，第二条消息必然已被接纳。
type waitingCall struct {
	context.Context
	queued chan struct{}
}

func (c waitingCall) Done() <-chan struct{} {
	select {
	case c.queued <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestActorCallQueueSettlement(t *testing.T) {
	for _, mode := range []string{"清队", "排队取消"} {
		t.Run(mode, func(t *testing.T) {
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			var skipped atomic.Int32
			_, e := actorNode(t, nil, func(_ node.Context, input any) ([]byte, error) {
				if input == "barrier" {
					return nil, nil
				}
				if input != nil {
					t.Error("未开工消息仍执行")
					return nil, nil
				}
				close(entered)
				<-resume
				return nil, nil
			})
			a, _, err := e.Activate(t.Context(), 1)
			if err != nil {
				t.Fatal(err)
			}
			if err = a.Deliver(1, node.Message{Route: 1}); err != nil {
				t.Fatal(err)
			}
			actorSignal(t, entered)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			queued, out := make(chan struct{}, 1), make(chan error, 1)
			req := call.Request{UID: 1, Route: 1, Input: "queued", NotStarted: func() { skipped.Add(1) }}
			go func() {
				_, err := call.Do(call.WithSource(waitingCall{ctx, queued}, call.Cluster), a, req)
				out <- err
			}()
			actorSignal(t, queued)
			if mode == "清队" {
				a.RequestStop()
				release()
				if err := actorSignal(t, out); !errors.Is(err, node.ErrActorNotStarted) {
					t.Fatal(err)
				}
			} else {
				cancel()
				if err := actorSignal(t, out); !errors.Is(err, context.Canceled) || skipped.Load() != 0 {
					t.Fatal("调用方离开不能结算未开工", err)
				}
				release()
				// 同邮箱的后续消息作为屏障，确认清队未依赖等待者。
				if err := a.Submit(t.Context(), 1, 1, "barrier", func(node.Result) { a.RequestStop() }); err != nil {
					t.Fatal(err)
				}
			}
			actorSignal(t, a.Done())
			if skipped.Load() != 1 {
				t.Fatal("未开工结算次数", skipped.Load())
			}
			if _, err := call.Do(call.WithSource(t.Context(), call.Cluster), a, req); !errors.Is(err, node.ErrActorNotStarted) || skipped.Load() != 2 {
				t.Fatal("拒绝未独立结算", err)
			}
		})
	}
}

func TestActorCallCancellationAndLateResult(t *testing.T) {
	type key struct{}
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var runs atomic.Int32
	ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), key{}, 42), time.Minute)
	defer cancel()
	_, e := actorNode(t, nil, func(c node.Context, input any) ([]byte, error) {
		if runs.Add(1) == 1 {
			want, _ := ctx.Deadline()
			if d, ok := c.Context().Deadline(); !ok || d != want || c.UID() != 42 || c.Actor().ID() != 7 || c.Context().Value(key{}) != 42 || call.RequireSource(c.Context(), call.Client) != nil {
				t.Error("原操作或身份丢失")
			}
			close(entered)
			<-resume
			if c.Context().Err() != context.Canceled {
				t.Error("取消未传给已开工的 Handler")
			}
			return []byte("late"), nil
		}
		return []byte("next"), nil
	})
	a, _, err := e.Activate(t.Context(), 7)
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan error, 1)
	req := call.Request{UID: 42, Route: 1, DirectChannel: metrics.KCP, NotStarted: func() { t.Error("已开工被误判为跳过") }}
	go func() { _, err := call.Do(call.WithSource(ctx, call.Client), a, req); out <- err }()
	actorSignal(t, entered)
	cancel()
	if err := actorSignal(t, out); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	release()
	body, err := call.Do(call.WithSource(t.Context(), call.Client), a, req)
	if err != nil || string(body) != "next" || runs.Load() != 2 {
		t.Fatal("迟到结果阻塞或污染后继调用", err)
	}
}

func TestActorCallOutcomeAndTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(rec))
	tracing.SetProvider(tp, nil)
	metrics.SetActorMetrics(true)
	t.Cleanup(func() {
		metrics.SetActorMetrics(false)
		tracing.SetProvider(nil, nil)
		_ = tp.Shutdown(context.Background())
	})
	method := &metrics.ActorMethod{Service: "test", Kind: "role", Method: "Role.Operation"}
	runtime := txn.NewRuntime()
	var commits atomic.Int32
	_, e := actorNode(t, nil, func(c node.Context, input any) ([]byte, error) {
		if call.RequireSource(c.Context(), call.Cluster) != nil || call.Begin(c, method) == nil {
			t.Error("来源或观测通道丢失")
		}
		c, child := call.StartHandler(c, method)
		if child == nil {
			t.Error("丢失子段")
		}
		if input == "panic" {
			defer tracing.Abort(child)
			err := runtime.Call(c.Context(), drainProcedure{func(tx *txn.Tx) error {
				tx.AfterCommit(func(context.Context) error { commits.Add(1); return nil })
				tx.AfterRollback(func(context.Context) { t.Error("提交后的异常触发回滚") })
				return nil
			}})
			if err != nil {
				return nil, err
			}
			panic("提交后异常")
		}
		tracing.End(child, nil)
		return []byte("ok"), nil
	})
	a, _, err := e.Activate(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{"panic", "return"} {
		rec.Reset()
		ctx, span := tracing.Root(t.Context(), "mesh")
		done := make(chan error, 1)
		go func() {
			body, err := call.Do(call.WithSource(ctx, call.Cluster), a, call.Request{UID: 1, Route: 1, Input: input, Method: method, NotStarted: func() { t.Error("已执行的调用被误报为未开工") }})
			if input == "return" && string(body) != "ok" {
				t.Error("后续正常请求未返回")
			}
			done <- err
		}()
		err = actorSignal(t, done)
		if (input == "panic" && !errors.Is(err, node.ErrActorPanicked)) || (input == "return" && err != nil) || commits.Load() != 1 || !span.IsRecording() {
			t.Fatal("执行结果、次数或父段归属错误", err)
		}
		tracing.End(span, err)
		ended := rec.Ended()
		if len(ended) != 2 || !ended[0].Parent().Equal(span.SpanContext()) || (ended[0].Status().Code == codes.Error) != (input == "panic") {
			t.Fatal("Handler 结束或父链错误")
		}
		attrs := map[string]bool{}
		for _, attr := range ended[1].Attributes() {
			attrs[string(attr.Key)] = true
		}
		if !attrs["tx.actor.wait_ns"] || attrs["tx.actor.handoff_ns"] != (input == "return") {
			t.Fatal("错误的等待或结果交接计时", attrs)
		}
	}
}

func BenchmarkActorCall(b *testing.B) {
	result := []byte{1}
	_, e := actorNode(b, nil, func(node.Context, any) ([]byte, error) { return result, nil })
	a, _, err := e.Activate(b.Context(), 1)
	if err != nil {
		b.Fatal(err)
	}
	body := []byte("benchmark")
	b.ReportAllocs()
	for b.Loop() {
		out, err := call.Do(call.WithSource(b.Context(), call.Cluster), a, call.Request{UID: 1, Route: 1, Input: body})
		if err != nil || len(out) != 1 {
			b.Fatal(err)
		}
	}
}

// 让关闭与真实 Actor 中已接纳的根事务交错。嵌套和提交后同步过程均不能再次投递到已停邮箱。
func TestActorProcedureDrainAndExit(t *testing.T) {
	wb := &sharedDrainWriteBack{}
	procedure, err := server.NewCModProcedureBuilder().WriteBack(wb).Build()
	if err != nil {
		t.Fatal(err)
	}
	entered, closing, proceed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	following, finish := make(chan struct{}), make(chan struct{})
	next := sync.OnceFunc(func() { close(proceed) })
	release := sync.OnceFunc(func() { close(finish) })
	var nested, followed, flushed atomic.Int32
	r := openNetwork(t)
	var nid string
	var cleaned atomic.Bool
	var actor *node.Actor
	root := drainProcedure{func(tx *txn.Tx) error {
		close(entered)
		<-proceed
		if err := tx.Call(drainProcedure{func(*txn.Tx) error { nested.Add(1); return nil }}); err != nil {
			return err
		}
		return tx.CallAfterCommit(drainProcedure{func(*txn.Tx) error {
			close(following)
			<-finish
			followed.Add(1)
			return nil
		}})
	}}
	app, err := server.New(server.Config{AppID: "actor-procedure", Cluster: r.config}).CMods(procedure).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode, server.CModProcedure}},
		Factory: func(c server.Context) (server.Service, error) {
			nid = c.CModNode().ID()
			if err := c.CModNode().OnClose(func() { close(closing) }); err != nil {
				return nil, err
			}
			e, err := lifecycle.New(c.CModNode(), "role", 1, func(context.Context, int64) error { return nil })
			if err != nil {
				return nil, err
			}
			exec := c.CModProcedure()
			if err = e.Kind().AddMethod(1, func(c node.Context, _ any) ([]byte, error) {
				c.Defer(func() { cleaned.Store(true) })
				return nil, exec.Call(c.Context(), root)
			}); err != nil {
				return nil, err
			}
			return &serviceCloseFixture{
				start: func(ctx context.Context) error {
					a, _, err := e.Activate(ctx, 1)
					actor = a
					return err
				},
				stop: func(ctx context.Context) error {
					confirmed, err := r.Confirmed(ctx, nid)
					if err != nil {
						return err
					}
					if confirmed || flushed.Load() != 1 || wb.drains.Load() != 1 {
						return errors.New("服务收尾早于最终写回或退出确认早于服务收尾")
					}
					return nil
				},
				flush: func(context.Context) error {
					if !cleaned.Load() {
						return errors.New("Actor 请求未收尾就开始写回")
					}
					if followed.Load() != 1 {
						return errors.New("同步后续未结束就开始写回")
					}
					flushed.Add(1)
					return nil
				},
			}, nil
		},
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), server.RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { next(); release(); _ = app.Stop(context.Background()) })
	result, stopped := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := call.Do(call.WithSource(t.Context(), call.Cluster), actor, call.Request{UID: 1, Route: 1})
		result <- err
	}()
	actorSignal(t, entered)
	go func() { stopped <- app.Stop(t.Context()) }()
	actorSignal(t, closing)
	if err := actor.Deliver(1, node.Message{Route: 1}); !errors.Is(err, node.ErrActorNotStarted) {
		t.Fatal("停服仍接纳新投递", err)
	}
	next()
	actorSignal(t, following)
	if nested.Load() != 1 || flushed.Load() != 0 || wb.drains.Load() != 0 {
		t.Fatal("嵌套过程被拒绝或在后续动作完成前写回")
	}
	release()
	if err = actorSignal(t, result); err != nil {
		t.Fatal(err)
	}
	if err = actorSignal(t, stopped); err != nil {
		t.Fatal(err)
	}
	if confirmed, err := r.Confirmed(t.Context(), nid); err != nil || !confirmed || wb.stops.Load() != 1 {
		t.Fatal("正常退出未完成")
	}
}
