package server_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/actor/call"
	"github.com/ngnl47/tx/modules/actor/lifecycle"
	"github.com/ngnl47/tx/modules/entitycache"
	"github.com/ngnl47/tx/modules/txn"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
	"go.opentelemetry.io/otel/trace"
)

type localActorService struct {
	initService
	CMods struct{ ActorRuntime *actor.Runtime }
	name  string
	start func(context.Context) error

	instance server.Context
	entities *lifecycle.Entities
}

func (s *localActorService) Start(ctx context.Context) error {
	if s.start != nil {
		return s.start(ctx)
	}
	return nil
}

// 只提供应用名，不能隐式要求集群配置、发现目录或业务监听。
func startLocalActors(t *testing.T, services ...*localActorService) (*server.Server, error) {
	t.Helper()
	t.Setenv("TX_CLUSTER_CONFIG", t.TempDir()+"/missing.toml")
	var regs []server.ServiceRegistration
	var names []string
	for _, s := range services {
		regs = append(regs, registration(s.name, s, cmod.Require("actor-runtime")))
		names = append(names, s.name)
	}
	app, err := server.New(server.Config{AppID: "local"}).Services(regs...).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return app, app.Start(t.Context(), server.RunOptions{Services: names})
}

// 同一进程内的两个实例登记同名 Kind、相同方法号，激活同一实体编号。
// 冷建核验和方法执行都必须切到目标授权，只有同实例调用可以继续原事务。
func TestActorRuntimeLocalProvider(t *testing.T) {
	type scope struct {
		provider txruntime.Provider
		tx       *txn.Tx
		cache    *entitycache.Runtime
		traceID  trace.TraceID
		deadline time.Time
	}
	snapshot := func(ctx context.Context) scope {
		current, _ := txn.FromContext(ctx)
		d, _ := ctx.Deadline()
		return scope{
			provider: txruntime.ProviderFrom(ctx), tx: current, cache: entitycache.FromContext(ctx),
			traceID: trace.SpanContextFromContext(ctx).TraceID(), deadline: d,
		}
	}
	game, sched := &localActorService{name: "game"}, &localActorService{name: "sched"}
	var cold, handler scope
	for _, s := range []*localActorService{game, sched} {
		s.run = func(c server.Context) error {
			r := s.CMods.ActorRuntime
			if r == nil || r.Name() != s.name || r.ID() != c.Instance().ID {
				return errors.New("本地运行时未取得正确实例身份")
			}
			switch any(r).(type) {
			case cmod.Quiescer, cmod.Stopper, cmod.Opener:
				return errors.New("借用者取得了生命周期控制权")
			}
			s.instance = c
			e, err := lifecycle.New(r, "role", 2, func(ctx context.Context, _ int64) error {
				cold = snapshot(ctx)
				return nil
			})
			if err != nil {
				return err
			}
			s.entities = e
			if err := e.Kind().AddMethod(7, func(c actor.Context, _ any) ([]byte, error) {
				handler = snapshot(c.Context())
				return []byte(s.name), call.RequireSource(c.Context(), call.Local)
			}); err != nil {
				return err
			}
			if err := e.Kind().Expose(7, actor.Route{Handler: func(actor.Context) {}}); err == nil {
				return errors.New("仅本地执行却可发布单向路由")
			}
			return nil
		}
	}
	if _, err := startLocalActors(t, game, sched); err != nil {
		t.Fatal(err)
	}
	if game.instance.Runtime() == sched.instance.Runtime() || game.CMods.ActorRuntime.ID() == sched.CMods.ActorRuntime.ID() {
		t.Fatal("不同实例共用了身份或动态授权")
	}
	for _, s := range []*localActorService{game, sched} {
		if instance := s.instance.Instance(); instance.EntityHost || len(instance.Endpoints) != 0 {
			t.Fatalf("%s 仅本地执行却公布端点或承载资格 %+v", s.name, instance)
		}
	}
	if err := game.entities.Kind().AddMethod(8, func(actor.Context, any) ([]byte, error) { return nil, nil }); err == nil {
		t.Fatal("运行期仍可修改方法表")
	}
	for i, tc := range []struct {
		name string
		from txruntime.Provider
		to   *localActorService
		id   int64
	}{
		{"同实例", game.instance.Runtime(), game, 19},
		{"跨实例", game.instance.Runtime(), sched, 19},
		{"无来源", nil, game, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
				TraceID: trace.TraceID{byte(i + 1)}, SpanID: trace.SpanID{1},
			}))
			if tc.from != nil {
				ctx = txruntime.Bind(ctx, tc.from)
			}
			ctx = entitycache.Bind(ctx, new(entitycache.Runtime))
			err := txn.NewRuntime().Call(ctx, drainProcedure{func(tx *txn.Tx) error {
				ctx := tx.Context()
				source := snapshot(ctx)
				if source.tx != tx || source.cache == nil || source.provider != tc.from {
					return errors.New("来源实例上下文不完整")
				}
				want := source
				want.provider = tc.to.instance.Runtime()
				if tc.from != want.provider {
					want.tx, want.cache = nil, nil
				}
				a, fresh, err := tc.to.entities.Activate(ctx, tc.id)
				if err != nil {
					return err
				}
				if !fresh || cold != want {
					return errors.New("冷建未按目标实例核验或共享了其他实例的 Actor")
				}
				body, err := call.Do(call.WithSource(ctx, call.Local), a, call.Request{UID: 23, Route: 7})
				if err != nil {
					return err
				}
				if string(body) != tc.to.name || handler != want || snapshot(ctx) != source {
					return errors.New("本地调用未隔离目标授权和调用方上下文")
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestActorRuntimeRequiresDirectGrant(t *testing.T) {
	consumer := &projectStart{run: func(cmod.Context) error { return errors.New("预检遗漏间接授权") }}
	project := server.Project{CMods: []cmod.Registration{
		cmod.Define(cmod.Spec{Name: "consumer", Requires: []cmod.Requirement{cmod.Require("actor-runtime")}},
			func(cmod.Unit) (*projectStart, error) { return consumer, nil }),
	}}
	s := &localActorService{name: "game"}
	app, err := project.New(server.Config{AppID: "grant"}).Services(registration(s.name, s, cmod.Require("consumer"))).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), server.RunOptions{Services: []string{s.name}})
	if err == nil || !strings.Contains(err.Error(), "CMods.ActorRuntime") || !strings.Contains(err.Error(), "直接依赖") {
		t.Fatalf("应在预检拒绝间接注入 %v", err)
	}
}

func TestActorRuntimeRollback(t *testing.T) {
	for _, stage := range []string{"Init", "Start"} {
		t.Run(stage, func(t *testing.T) {
			want := errors.New("模拟启动失败")
			s := &localActorService{name: "game"}
			var k *actor.Kind
			var a *actor.Actor
			s.run = func(server.Context) error {
				var err error
				k, err = s.CMods.ActorRuntime.RegisterActorKind("role", 2, nil)
				if err != nil {
					return err
				}
				if _, _, err := k.Activate(t.Context(), 19); err == nil {
					return errors.New("装配未完成时允许激活")
				}
				if stage == "Init" {
					return want
				}
				return nil
			}
			s.start = func(ctx context.Context) error {
				var err error
				a, _, err = k.Activate(ctx, 19)
				if err != nil {
					return err
				}
				return want
			}
			if _, err := startLocalActors(t, s); !errors.Is(err, want) {
				t.Fatal("回滚原因错误", err)
			}
			if _, _, err := k.Activate(t.Context(), 20); err == nil {
				t.Fatal("回滚后仍允许激活")
			}
			if stage == "Start" {
				actorSignal(t, a.Done())
			}
		})
	}
}

// 关闭钩子依赖服务任务先退出，钩子登记的收尾和已开工的 Handler 都要纳入排水。
func TestActorRuntimeDrain(t *testing.T) {
	s := &localActorService{name: "game"}
	entered, resume := make(chan struct{}), make(chan struct{})
	taskStopped, finish := make(chan struct{}), make(chan struct{})
	finished := make(chan struct{})
	releaseHandler := sync.OnceFunc(func() { close(resume) })
	releaseTask := sync.OnceFunc(func() { close(finish) })
	defer releaseHandler()
	defer releaseTask()

	var k *actor.Kind
	hook := make(chan error, 1)
	s.run = func(c server.Context) error {
		r := s.CMods.ActorRuntime
		var err error
		k, err = r.RegisterActorKind("role", 2, nil)
		if err != nil {
			return err
		}
		if err := k.AddMethod(7, func(actor.Context, any) ([]byte, error) {
			close(entered)
			<-resume
			return nil, nil
		}); err != nil {
			return err
		}
		if err := c.Tasks().Go(func(ctx context.Context) { <-ctx.Done(); close(taskStopped) }); err != nil {
			return err
		}
		return r.OnClose(func() {
			<-taskStopped
			hook <- r.Task(func() { <-finish; close(finished) })
		})
	}
	app, err := startLocalActors(t, s)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	a, _, err := k.Activate(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	result, drained := make(chan error, 1), make(chan error, 1)
	if err := a.Submit(ctx, 1, 7, nil, func(out actor.Result) { result <- out.Err }); err != nil {
		t.Fatal(err)
	}
	actorSignal(t, entered)
	go func() { drained <- app.Drain(ctx) }()
	if err := actorSignal(t, hook); err != nil {
		t.Fatal("关闭钩子无法登记后续任务", err)
	}
	if _, _, err := k.Activate(ctx, 2); err == nil {
		t.Fatal("排水时仍可激活实体")
	}
	if err := a.Deliver(1, actor.Message{Route: 7}); !errors.Is(err, actor.ErrActorNotStarted) {
		t.Fatal("排水时仍接纳后续消息", err)
	}
	releaseHandler()
	if err := actorSignal(t, result); err != nil {
		t.Fatal(err)
	}
	actorSignal(t, a.Done())
	select {
	case err := <-drained:
		t.Fatal("关闭钩子登记的任务尚未退出，排水已返回", err)
	default:
	}
	releaseTask()
	if err := actorSignal(t, drained); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("排水完成时钩子登记的任务仍未执行完毕")
	}
}
