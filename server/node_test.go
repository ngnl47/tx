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

	"github.com/ngnl47/tx/lifecycle"
	node "github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/server"
)

// HTTP 服务单启时，未选中的 Cluster 即使配置不可用，也不应连接或创建 Node。
func TestLoginOnlyDoesNotCreateNode(t *testing.T) {
	login := &httpLogin{}
	app, err := server.New(server.Config{AppID: "login-only"}).Services(server.ServiceRegistration{
		Spec:    server.ServiceSpec{Name: "login"},
		Factory: func(server.Context) (server.Service, error) { return login, nil },
	}, server.ServiceRegistration{
		Spec:    server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
		Factory: func(server.Context) (server.Service, error) { t.Error("构造了未选中服务"); return nil, nil },
	}).Build()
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

// Node 启动后已经公布 Work，只有全部服务启动成功后才能通过本地业务准入。
func TestServiceNodeWorkBeforeAdmission(t *testing.T) {
	r := openNetwork(t)
	var admission lifecycle.Admission
	app, err := server.New(server.Config{AppID: "node-ready", Cluster: r.config}).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
		Factory: func(c server.Context) (server.Service, error) {
			admission = c.Admission()
			return &serviceCloseFixture{start: func(context.Context) error {
				members := r.members(t)
				if len(members) != 1 {
					return fmt.Errorf("未登记节点 %v", members)
				}
				member := members[0]
				if member.ID != c.CModNode().ID() || member.State != cluster.Work.String() {
					return fmt.Errorf("启动期间尚未登记 Node %+v", member)
				}
				finish, err := admission.Enter()
				if err == nil {
					finish()
				}
				if !errors.Is(err, lifecycle.ErrNotReady) {
					return fmt.Errorf("Start 返回前准入结果 %v", err)
				}
				return nil
			}}, nil
		},
	}).Build()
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

// 真实 due Node 在所有服务绑定后才登记路由，原生 Actor 分别处理两个服务的请求。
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
				var proxies []*node.Node
				for _, name := range registrations {
					route := int32(101)
					if name == "fightroom" {
						route = 102
					}
					builder.Services(server.ServiceRegistration{
						Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode}},
						Factory: func(c server.Context) (server.Service, error) {
							proxy := c.CModNode()
							if proxy.ID() == c.Instance().ID {
								t.Error("Node 与进程身份混用")
							}
							proxies = append(proxies, proxy)
							initialized.Add(1)
							if err := proxy.OnClose(func() { closed.Add(1) }); err != nil {
								return nil, err
							}
							return &routeService{name: name, route: route, proxy: proxy, received: received, starts: &started, nodes: &proxies}, nil
						},
					})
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
				// 外部 Gate 可以同时验证单 Node 和双 Node 的路由；Node.Deliver 不投递自身。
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
				server.ServiceRegistration{Spec: server.ServiceSpec{Name: "login"}, Factory: func(server.Context) (server.Service, error) { return initService{}, nil }},
				server.ServiceRegistration{Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}}, Factory: func(server.Context) (server.Service, error) { return initService{}, nil }},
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

// 同一进程已启用 Cluster 和 Node，服务仍只能取得自己直接声明的能力。
func TestServiceNodeAndClusterAccess(t *testing.T) {
	for _, forbidden := range []server.CModID{server.CModCluster, server.CModNode} {
		t.Run(string(forbidden), func(t *testing.T) {
			r := openNetwork(t)
			app, err := server.New(server.Config{AppID: "scoped-access", Cluster: r.config}).Services(
				server.ServiceRegistration{
					Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
					Factory: func(c server.Context) (server.Service, error) {
						if c.CModNode() == nil {
							return nil, errors.New("未取得已声明的服务 Node")
						}
						if forbidden == server.CModCluster {
							c.CModCluster()
						}
						return initService{}, nil
					},
				},
				server.ServiceRegistration{
					Spec: server.ServiceSpec{Name: "gate", Requires: []server.CModID{server.CModCluster}},
					Factory: func(c server.Context) (server.Service, error) {
						if c.CModCluster() == nil {
							return nil, errors.New("未取得已声明的 Cluster")
						}
						if forbidden == server.CModNode {
							c.CModNode()
						}
						return initService{}, nil
					},
				},
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = app.Stop(context.Background()) })
			err = app.Start(t.Context(), server.RunOptions{Services: []string{"gate", "game"}})
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("requested CMod %q", forbidden)) {
				t.Fatalf("未拒绝未声明的 %s: %v", forbidden, err)
			}
			if len(r.members(t)) != 0 {
				t.Fatal("依赖错误时提前开放了 Node")
			}
		})
	}
}

// 构造或绑定失败时，各服务已准备的 Node 都在开放监听之前销毁，失败只返回一次。
func TestBindingFailureDestroysUnopenedNode(t *testing.T) {
	for _, failFactory := range []bool{false, true} {
		t.Run(fmt.Sprint(failFactory), func(t *testing.T) {
			r := openNetwork(t)
			var views []*node.Node
			want := errors.New("Game 初始化失败")
			builder := server.New(server.Config{AppID: "failed-binding", Cluster: r.config})
			for _, name := range []string{"game", "fightroom"} {
				builder.Services(server.ServiceRegistration{
					Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode}},
					Factory: func(c server.Context) (server.Service, error) {
						views = append(views, c.CModNode())
						if err := c.CModNode().AddRouteHandler(101, func(node.Context) {}, node.RouteOptions{}); err != nil {
							return nil, err
						}
						if name == "game" {
							if failFactory {
								return nil, want
							}
							return &serviceCloseFixture{init: func(context.Context) error { return want }}, nil
						}
						return initService{}, nil
					},
				})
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
				if v.OnClose(func() {}) == nil {
					t.Fatal("回滚后节点仍可装配")
				}
				if confirmed, err := r.Confirmed(t.Context(), v.ID()); err != nil || confirmed {
					t.Fatalf("回滚后正常退出标记 = %v, %v", confirmed, err)
				}
			}
		})
	}
}

type initService struct{}

func (initService) Init(context.Context) error { return nil }

func TestCModOpenFailureRollsBack(t *testing.T) {
	want := errors.New("通信入口开放失败")
	mod := &failedOpenCMod{err: want}
	app, err := server.New(server.Config{AppID: "open-failure"}).CMods(mod).Services(server.ServiceRegistration{
		Spec:    server.ServiceSpec{Name: "game", Requires: []server.CModID{"test-listener"}},
		Factory: func(server.Context) (server.Service, error) { return initService{}, nil },
	}).Build()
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

func (*failedOpenCMod) Spec() server.CModSpec          { return server.CModSpec{ID: "test-listener"} }
func (*failedOpenCMod) Start(server.CModContext) error { return nil }
func (m *failedOpenCMod) Open(context.Context) error   { m.opened = true; return m.err }
func (m *failedOpenCMod) Stop(context.Context) error   { m.stopped = true; return nil }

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
	name     string
	route    int32
	proxy    *node.Node
	received chan<- string
	starts   *atomic.Int32
	nodes    *[]*node.Node
	kind     *node.Kind
}

func (s *routeService) Init(context.Context) error {
	if s.starts.Load() != 0 || s.proxy.State() != cluster.Shut {
		return errors.New("绑定完成前 Node 已经启动")
	}
	k, err := s.proxy.RegisterActorKind(s.name, 1, nil)
	if err != nil {
		return err
	}
	s.kind = k
	if err = k.AddMethod(s.route, func(node.Context, any) ([]byte, error) {
		s.received <- s.name
		return nil, nil
	}); err != nil {
		return err
	}
	return k.Expose(s.route, node.Route{RouteOptions: node.RouteOptions{Authorized: true}, Handler: func(c node.Context) {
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

// Node 已 Hang 但原 Close Hook 尚未结束时，服务 Flush 和依赖释放都必须等待。
func TestNodeCloseHookPrecedesFlush(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var hookDone atomic.Bool

	var proxy *node.Node
	r := openNetwork(t)
	app, err := server.New(server.Config{AppID: "node-drain", Cluster: r.config}).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "world", Requires: []server.CModID{server.CModNode}},
		Factory: func(c server.Context) (server.Service, error) {
			proxy = c.CModNode()
			if err := proxy.OnClose(func() { close(entered); <-release; hookDone.Store(true) }); err != nil {
				return nil, err
			}
			return &nodeFlushService{flush: func() error {
				if !hookDone.Load() || len(r.members(t)) != 1 {
					return errors.New("写回时 Node Hook 未结束或依赖提前关闭")
				}
				return nil
			}}, nil
		},
	}).Build()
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
		t.Fatal("没有开始 Node Close")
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

type nodeFlushService struct{ flush func() error }

func (s *nodeFlushService) Init(context.Context) error  { return nil }
func (s *nodeFlushService) Flush(context.Context) error { return s.flush() }

// 不启用 tx Discovery 的原生 Node 也必须有独立身份，避免覆盖另一进程的 due 注册。
func TestNodeOnlyServersHaveDistinctIdentity(t *testing.T) {
	r := openNetwork(t)
	var ids []string
	for i := 0; i < 2; i++ {
		app, err := server.New(server.Config{AppID: "native-node", Cluster: r.config}).Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
			Factory: func(c server.Context) (server.Service, error) {
				ids = append(ids, c.CModNode().ID())
				return initService{}, nil
			},
		}).Build()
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
