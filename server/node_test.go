package server_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/server"
)

// HTTP 服务单启时，未选中服务的通信、执行和定位资源均不启动。
func TestLoginOnlyDoesNotCreateNode(t *testing.T) {
	login := &httpLogin{}
	app, err := server.New(server.Config{AppID: "login-only"}).Services(
		registration("login", login),
		nodeRegistration("game", &initService{run: func(server.Context) error { t.Error("初始化了未选中服务"); return nil }}),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.Start(ctx, server.RunOptions{Services: []string{"login"}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	client := &http.Client{Timeout: time.Second}
	response, err := client.Get("http://" + login.address)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("HTTP 状态 = %d", response.StatusCode)
	}
}

// 本地执行可供启动钩子使用，远端的首次分配必须等待准入开放。
func TestServiceNodeWorkAfterAdmission(t *testing.T) {
	r := openNetwork(t)
	var admission lifecycle.Admission
	var receiver *cluster.OneWay
	var host *server.EntityHost
	var id string
	var events []string
	input := &projectInput{name: "input", events: &events}
	input.open = func() error {
		if len(r.members(t)) != 0 {
			return errors.New("可失败的输入准备尚未结束即公布了 Work")
		}
		return nil
	}
	input.start = func() {
		members := r.members(t)
		if len(members) != 1 || members[0].ID != id || members[0].State != cluster.Work.String() {
			t.Errorf("主动领取早于 Work 公布 %v", members)
		}
	}
	app, err := fixtureProject("input", input).New(server.Config{AppID: "node-ready", Cluster: r.config}).Services(nodeRegistration("game", &nodeFixture{
		init: func(_ *actor.Runtime, c server.Context) error {
			receiver, host, id = c.CModOneWay(), c.CModEntityHost(), c.Instance().ID
			admission = c.Admission()
			return nil
		},
		start: func(context.Context) error {
			members := r.members(t)
			if len(members) != 0 || receiver.State() != cluster.Work {
				return fmt.Errorf("启动钩子中本地状态 %v，外部候选 %v", receiver.State(), members)
			}
			if _, err := host.BindLocal(t.Context(), 1001); err == nil {
				return errors.New("尚未公布的节点提前建立持久归属")
			}
			finish, err := admission.Enter()
			if err == nil {
				finish()
			}
			if !errors.Is(err, lifecycle.ErrNotReady) {
				return fmt.Errorf("Start 返回前准入结果 %v", err)
			}
			return nil
		},
	}, cmod.Require("input"))).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), server.RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if len(events) != 2 || events[1] != "start input" {
		t.Fatalf("主动输入未启动 %v", events)
	}
	finish, err := admission.Enter()
	if err != nil {
		t.Fatal(err)
	}
	finish()
	if err := app.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if finish, err := admission.Enter(); err == nil {
		finish()
		t.Fatal("排水后仍允许新业务")
	}
}

// 所有服务完成装配后才登记路由，两个实例各自的 ActorRuntime 分别处理请求。
func TestServiceNodeRegistrationAndSelectionOrder(t *testing.T) {
	for _, registrations := range [][]string{{"game", "fightroom"}, {"fightroom", "game"}} {
		for _, selected := range [][]string{{"game", "fightroom"}, {"fightroom", "game"}, {"game"}, {"fightroom"}} {
			t.Run(fmt.Sprint(registrations, selected), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				r := openNetwork(t)
				var initialized, started, closed atomic.Int32
				received := make(chan string, 4)
				created := make(map[string]int)
				builder := server.New(server.Config{
					AppID: "service-node", Cluster: r.config,
					NodeFailures: func(service string) func(string) {
						created[service]++
						return nil
					},
				})
				var proxies []*cluster.OneWay
				for _, name := range registrations {
					route := int32(101)
					if name == "fightroom" {
						route = 102
					}
					builder.Services(nodeRegistration(name, &routeService{
						t: t, name: name, route: route, received: received, starts: &started, nodes: &proxies,
						initialized: &initialized, closed: &closed,
					}))
				}
				app, err := builder.Build()
				if err != nil {
					t.Fatal(err)
				}
				if len(created) != 0 || len(proxies) != 0 || len(r.members(t)) != 0 {
					t.Fatal("Build 提前创建 Node")
				}
				if err := app.Start(ctx, server.RunOptions{Services: selected}); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := app.Stop(context.Background()); err != nil {
						t.Error(err)
					}
				})
				if len(proxies) == 2 && proxies[0] == proxies[1] {
					t.Fatal("服务错误地共享 Node")
				}
				instances := r.members(t)
				if len(created) != len(selected) || len(instances) != len(selected) {
					t.Fatalf("Node 数有误 %v, 创建次数 %v", instances, created)
				}
				ids, endpoints := map[string]bool{}, map[string]bool{}
				for _, ins := range instances {
					if ids[ins.ID] || endpoints[ins.Endpoint] || len(ins.Routes) != 1 {
						t.Fatalf("Node 身份、端点或路由不独立: %+v", instances)
					}
					ids[ins.ID], endpoints[ins.Endpoint] = true, true
				}
				// 外部 Gate 能同时验证单服务和组合部署的路由。
				sender := nativeGateClient(t, ctx, "registration-test-gate", 1, r)
				for _, name := range selected {
					if created[name] != 1 {
						t.Fatalf("%s 初始化次数 %d", name, created[name])
					}
					route := int32(101)
					if name == "fightroom" {
						route = 102
					}
					sendNativeFrame(t, sender, route, nil)

					select {
					case actual := <-received:
						if actual != name {
							t.Fatalf("路由错投到 %s", actual)
						}
					case <-ctx.Done():
						t.Fatal("原生 Actor 未执行请求", ctx.Err())
					}
				}
				if err := app.Stop(ctx); err != nil {
					t.Fatal(err)
				}
				want := int32(len(selected))
				if initialized.Load() != want || started.Load() != want || closed.Load() != want {
					t.Fatalf("服务初始化、启动和关闭次数 = %d/%d/%d", initialized.Load(), started.Load(), closed.Load())
				}
				if len(r.members(t)) != 0 {
					t.Fatal("Node 未全部注销")
				}
			})
		}
	}
}

func TestNodeConfigurationIsSelectedLazily(t *testing.T) {
	for _, name := range []string{"login", "game"} {
		t.Run(name, func(t *testing.T) {
			app, err := server.New(server.Config{AppID: "lazy-node"}).Services(
				registration("login", &initService{}),
				nodeRegistration("game", &initService{}),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(context.Background(), server.RunOptions{Services: []string{name}})
			if (err != nil) != (name == "game") {
				t.Fatalf("未配置 Node 时启动 %s = %v", name, err)
			}
			if err := app.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 初始化已完成时，即使通信没有准备成功，服务也会执行排水钩子。
type rollbackSender struct {
	CMods   struct{ OneWay *cluster.OneWay }
	drained bool
	state   cluster.State
	err     error
}

func (*rollbackSender) Init(context.Context) error { return nil }

func (s *rollbackSender) Drain(ctx context.Context) error {
	s.drained = true
	s.state = s.CMods.OneWay.State()
	s.err = s.CMods.OneWay.Tell(ctx, "other", 42, actor.Message{Route: 1})
	return nil
}

// 捕获实例的参数传递遗漏。六槽能装下 Tell，却装不下同上限的最大组播。
func TestNodeRejectsUndersizedDownlinkSlotBeforePublication(t *testing.T) {
	r := openNetwork(t)
	cfg := r.configFor("node-budget")
	cfg.Cluster.ConnectionsPerTarget = 6
	svc := &rollbackSender{}
	app, err := server.New(cfg).Services(nodeRegistration("game", svc)).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer app.Stop(ctx)
	err = app.Start(t.Context(), server.RunOptions{Services: []string{"game"}})
	if err == nil || !strings.Contains(err.Error(), "Node → Gate") || !strings.Contains(err.Error(), "connectionsPerTarget=6") {
		t.Fatalf("预期按实例参数拒绝下行，实际 %v", err)
	}
	if !svc.drained || svc.state != cluster.Shut || !errors.Is(svc.err, lifecycle.ErrNotReady) {
		t.Fatalf("回滚未安全拒绝投递，已排水 %t，通信状态 %v，错误 %v", svc.drained, svc.state, svc.err)
	}
	if len(r.members(t)) != 0 {
		t.Fatal("配置失败后留下了可用的 Node")
	}
}

// 同一进程已有可承载实体的接收服务，其他服务仍只能取得自己直接声明的能力。
func TestServiceCommunicationAccess(t *testing.T) {
	for _, forbidden := range []server.CModID{server.CModLocator, server.CModOneWay, server.CModEntityHost, server.CModActorRuntime} {
		t.Run(string(forbidden), func(t *testing.T) {
			r := openNetwork(t)
			app, err := server.New(server.Config{AppID: "scoped-access", Cluster: r.config}).Services(
				nodeRegistration("game", &nodeFixture{}),
				registration("sender", &initService{run: func(c server.Context) error {
					if c.CModOneWay() == nil {
						return errors.New("未取得已声明的发送能力")
					}
					switch forbidden {
					case server.CModLocator:
						c.CModLocator()
					case server.CModActorRuntime:
						c.CModActorRuntime()
					case server.CModEntityHost:
						c.CModEntityHost()
					}
					return nil
				}}, cmod.Require("oneway")),
				registration("reader", &initService{run: func(c server.Context) error {
					if c.CModLocator() == nil {
						return errors.New("未取得已声明的定位能力")
					}
					if forbidden == server.CModOneWay {
						c.CModOneWay()
					}
					return nil
				}}, cmod.Require("locator")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = app.Stop(context.Background()) })
			err = app.Start(t.Context(), server.RunOptions{Services: []string{"game", "sender", "reader"}})
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("requested CMod %q", forbidden)) {
				t.Fatalf("未拒绝未声明的 %s: %v", forbidden, err)
			}
			if len(r.members(t)) != 0 {
				t.Fatal("依赖错误时提前开放了接收入口")
			}
		})
	}
}

// 首个或后一个服务绑定失败时，所有已准备的 Node 都在开放监听之前销毁。
func TestBindingFailureDestroysUnopenedNode(t *testing.T) {
	for _, failed := range []string{"game", "fightroom"} {
		t.Run(failed, func(t *testing.T) {
			r := openNetwork(t)
			var views []*actor.Runtime
			want := errors.New(failed + " 初始化失败")
			builder := server.New(server.Config{AppID: "failed-binding", Cluster: r.config})
			for _, name := range []string{"game", "fightroom"} {
				builder.Services(nodeRegistration(name, &nodeFixture{
					init: func(n *actor.Runtime, _ server.Context) error {
						views = append(views, n)
						if err := n.AddRouteHandler(101, func(actor.Context) {}, actor.RouteOptions{}); err != nil {
							return err
						}
						if name == failed {
							return want
						}
						return nil
					},
				}))
			}
			app, err := builder.Build()
			if err != nil {
				t.Fatal(err)
			}
			if err := app.Start(context.Background(), server.RunOptions{Services: []string{"game", "fightroom"}}); !errors.Is(err, want) {
				t.Fatalf("启动错误 = %v", err)
			}
			if len(views) == 0 || len(r.members(t)) != 0 {
				t.Fatal("未创建节点或提前登记")
			}
			for _, v := range views {
				if v.AddRouteHandler(102, func(actor.Context) {}, actor.RouteOptions{}) == nil {
					t.Fatal("回滚后节点仍可装配")
				}
				if confirmed, err := r.Confirmed(t.Context(), v.ID()); err != nil || confirmed {
					t.Fatalf("回滚后正常退出标记 = %v, %v", confirmed, err)
				}
			}
		})
	}
}

func TestCModOpenFailureRollsBack(t *testing.T) {
	want := errors.New("通信入口开放失败")
	mod := &failedOpenCMod{err: want}
	app, err := fixtureProject("test-listener", mod).New(server.Config{AppID: "open-failure"}).Services(
		registration("game", &initService{}, cmod.Require("test-listener")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(context.Background(), server.RunOptions{Services: []string{"game"}})
	if !errors.Is(err, want) || !mod.opened || !mod.stopped {
		t.Fatalf("开放失败未回滚: err=%v opened=%v stopped=%v", err, mod.opened, mod.stopped)
	}
}

type failedOpenCMod struct {
	err             error
	opened, stopped bool
}

func (*failedOpenCMod) Start(cmod.Context) error     { return nil }
func (m *failedOpenCMod) Open(context.Context) error { m.opened = true; return m.err }
func (m *failedOpenCMod) Stop(context.Context) error { m.stopped = true; return nil }

type httpLogin struct {
	address string
	http    *http.Server
}

func (s *httpLogin) Init(context.Context) error { return nil }
func (s *httpLogin) Start(context.Context) error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	s.address = listener.Addr().String()
	s.http = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })}
	go s.http.Serve(listener)
	return nil
}
func (s *httpLogin) Stop(ctx context.Context) error {
	if s.http == nil {
		return nil
	}
	return s.http.Shutdown(ctx)
}

type routeService struct {
	name  string
	route int32
	CMods struct {
		OneWay       *cluster.OneWay
		ActorRuntime *actor.Runtime
	}
	t                   *testing.T
	initialized, closed *atomic.Int32
	received            chan<- string
	starts              *atomic.Int32
	nodes               *[]*cluster.OneWay
	kind                *actor.Kind
}

func (s *routeService) Init(ctx context.Context) error {
	if id := server.ServiceContext(ctx).Instance().ID; s.CMods.ActorRuntime.ID() != id || s.CMods.ActorRuntime.Name() != s.name {
		s.t.Error("本地执行未使用所属服务实例身份")
	}
	*s.nodes = append(*s.nodes, s.CMods.OneWay)
	s.initialized.Add(1)
	if err := s.CMods.ActorRuntime.OnClose(func() { s.closed.Add(1) }); err != nil {
		return err
	}
	if s.starts.Load() != 0 || s.CMods.OneWay.State() != cluster.Shut {
		return errors.New("绑定完成前 Node 已经启动")
	}
	k, err := s.CMods.ActorRuntime.RegisterActorKind(s.name, 1, nil)
	if err != nil {
		return err
	}
	s.kind = k
	if err = k.AddMethod(s.route, func(actor.Context, any) ([]byte, error) {
		s.received <- s.name
		return nil, nil
	}); err != nil {
		return err
	}
	return k.Expose(s.route, actor.Route{RouteOptions: actor.RouteOptions{Authorized: true}, Handler: func(c actor.Context) {
		if err := c.Next(); err != nil {
			s.received <- err.Error()
		}
	}})
}

func (s *routeService) Start(ctx context.Context) error {
	for _, p := range *s.nodes {
		if p.State() != cluster.Work {
			return errors.New("服务启动时 Node 尚未就绪")
		}
	}
	s.starts.Add(1)
	_, _, err := s.kind.Activate(ctx, 1)
	return err
}

// 通信已 Hang 但 ActorRuntime 的关闭钩子尚未结束时，服务 Flush 和依赖释放都必须等待。
func TestNodeCloseHookPrecedesFlush(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var hookDone atomic.Bool

	var proxy *cluster.OneWay
	r := openNetwork(t)
	app, err := server.New(server.Config{AppID: "node-drain", Cluster: r.config}).Services(nodeRegistration("world", &nodeFixture{
		init: func(n *actor.Runtime, c server.Context) error {
			proxy = c.CModOneWay()
			return n.OnClose(func() { close(entered); <-release; hookDone.Store(true) })
		},
		flush: func(context.Context) error {
			if !hookDone.Load() || len(r.members(t)) != 1 {
				return errors.New("写回时 ActorRuntime 关闭钩子未结束或依赖提前关闭")
			}
			return nil
		},
	})).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), server.RunOptions{Services: []string{"world"}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- app.Stop(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("没有开始执行关闭钩子")
	}
	if proxy.State() != cluster.Hang || len(r.members(t)) != 1 {
		t.Error("Node 没有关闸或提前 Destroy")
	}
	select {
	case err := <-done:
		t.Fatalf("Hook 未返回就结束关闭: %v", err)
	default:
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(r.members(t)) != 0 {
		t.Fatal("排水完成后未 Destroy")
	}
}

// 不启用 tx Discovery 的原生 Node 也必须有独立身份，避免覆盖另一进程的登记。
func TestNodeOnlyServersHaveDistinctIdentity(t *testing.T) {
	r := openNetwork(t)
	var ids []string
	for i := 0; i < 2; i++ {
		app, err := server.New(server.Config{AppID: "native-node", Cluster: r.config}).Services(nodeRegistration("game", &nodeFixture{
			init: func(n *actor.Runtime, _ server.Context) error { ids = append(ids, n.ID()); return nil },
		})).Build()
		if err != nil {
			t.Fatal(err)
		}
		if err := app.Start(t.Context(), server.RunOptions{Services: []string{"game"}}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := app.Stop(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	if ids[0] == ids[1] {
		t.Fatalf("独立 Server 共用 NID: %v", ids)
	}
}

func nodeRegistration(name string, svc server.Service, deps ...cmod.Requirement) server.ServiceRegistration {
	return registration(name, svc, append([]cmod.Requirement{
		cmod.Require("locator"), cmod.Require("entity-host"), cmod.Require("actor-runtime"),
		server.OneWayOptions{ReceiveActors: true},
	}, deps...)...)
}
