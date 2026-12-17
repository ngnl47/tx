package server_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"

	"github.com/dobyte/due/v2/cluster/node"
	dueproto "github.com/dobyte/due/v2/encoding/proto"
	dueerr "github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/locate"
	"github.com/dobyte/due/v2/registry"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/server"
)

// HTTP 服务单启时，清单中未选中的 Node 服务及其工厂都不得执行。
func TestLoginOnlyDoesNotCreateNode(t *testing.T) {
	login := &httpLogin{}
	app, err := server.New(server.Config{AppID: "login-only"}).Services(server.ServiceRegistration{
		Spec:    server.ServiceSpec{Name: "login"},
		Factory: func(server.Context) (server.Service, error) { return login, nil },
	}, server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
		Node: &server.NodeSpec{Factory: func(server.Context, server.NodeIdentity) (*node.Node, error) {
			t.Error("Login 单启调用了 Node 工厂")
			return nil, errors.New("未配置 Node")
		}},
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
	r := &nodeRegistry{}
	var admission lifecycle.Admission
	app, err := server.New(server.Config{AppID: "node-ready"}).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
		Node: &server.NodeSpec{Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
			return node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"),
				node.WithRegistry(r), node.WithLocator(nodeLocator{})), nil
		}},
		Factory: func(c server.Context) (server.Service, error) {
			admission = c.Admission()
			return &serviceCloseFixture{start: func(context.Context) error {
				r.mu.Lock()
				member := r.instances["game"]
				r.mu.Unlock()
				if member.ID != c.CModNode().GetID() || member.State != cluster.Work.String() {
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
				r := &nodeRegistry{}
				var created, initialized, started, closed, destroyed atomic.Int32
				received := make(chan string, 4)
				builder := server.New(server.Config{AppID: "service-node"})
				makeNode := func(c server.Context, id server.NodeIdentity) (*node.Node, error) {
					created.Add(1)
					if id.ID == c.Instance().ID {
						t.Error("Node 与进程身份混用")
					}
					n := node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"),
						node.WithRegistry(r), node.WithLocator(nodeLocator{}), node.WithCodec(dueproto.DefaultCodec))
					for hook, counter := range map[cluster.Hook]*atomic.Int32{cluster.Init: &initialized, cluster.Start: &started, cluster.Close: &closed, cluster.Destroy: &destroyed} {
						n.Proxy().AddHookListener(hook, func(*node.Proxy) { counter.Add(1) })
					}
					return n, nil
				}
				var proxies []*node.Proxy
				for _, name := range registrations {
					route := int32(101)
					if name == "fightroom" {
						route = 102
					}
					builder.Services(server.ServiceRegistration{
						Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode}},
						Node: &server.NodeSpec{Factory: makeNode},
						Factory: func(c server.Context) (server.Service, error) {
							proxy := c.CModNode()
							proxies = append(proxies, proxy)
							return &routeService{name: name, route: route, proxy: proxy, received: received, starts: &started, wantStarts: int32(len(selected))}, nil
						},
					})
				}
				app, err := builder.Build()
				if err != nil {
					t.Fatal(err)
				}
				if created.Load() != 0 {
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
				r.mu.Lock()
				instances := make(map[string]registry.ServiceInstance, len(r.instances))
				for name, ins := range r.instances {
					instances[name] = ins
				}
				registrationsCount := r.registrations
				r.mu.Unlock()
				if registrationsCount != len(selected) || len(instances) != len(selected) {
					t.Fatalf("登记次数或 Node 数有误: %d %+v", registrationsCount, instances)
				}
				ids, endpoints := map[string]bool{}, map[string]bool{}
				for _, ins := range instances {
					if ids[ins.ID] || endpoints[ins.Endpoint] || len(ins.Routes) != 1 {
						t.Fatalf("Node 身份、端点或路由不独立: %+v", instances)
					}
					ids[ins.ID], endpoints[ins.Endpoint] = true, true
				}
				// 外部 Gate 可以同时验证单 Node 和双 Node 的路由；Node.Deliver 不投递自身。
				sender := nativeGateClient(t, ctx, "registration-test-gate", 1, r, nodeLocator{})
				for _, name := range selected {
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
				if created.Load() != want || initialized.Load() != want || started.Load() != want || closed.Load() != want || destroyed.Load() != want {
					t.Fatalf("生命周期次数 = %d/%d/%d/%d/%d", created.Load(), initialized.Load(), started.Load(), closed.Load(), destroyed.Load())
				}
				r.mu.Lock()
				defer r.mu.Unlock()
				if r.deregistrations != len(selected) {
					t.Fatalf("摘除次数 = %d", r.deregistrations)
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

// 构造或绑定失败时，各服务已准备的 Node 都在开放监听之前销毁，失败只返回一次。
func TestBindingFailureDestroysUnopenedNode(t *testing.T) {
	for _, failFactory := range []bool{false, true} {
		t.Run(fmt.Sprint(failFactory), func(t *testing.T) {
			r := &nodeRegistry{}
			var created, destroyed atomic.Int32
			want := errors.New("Game 初始化失败")
			builder := server.New(server.Config{AppID: "failed-binding"})
			for _, name := range []string{"game", "fightroom"} {
				builder.Services(server.ServiceRegistration{
					Node: &server.NodeSpec{Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
						if failFactory && created.Load() == 1 {
							return nil, want
						}
						created.Add(1)
						n := node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"), node.WithRegistry(r), node.WithLocator(nodeLocator{}), node.WithCodec(dueproto.DefaultCodec))
						n.Proxy().AddHookListener(cluster.Destroy, func(*node.Proxy) { destroyed.Add(1) })
						return n, nil
					}},
					Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode}},
					Factory: func(c server.Context) (server.Service, error) {
						c.CModNode().AddRouteHandler(101, func(node.Context) {})
						if name == "game" {
							return nil, want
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
			if created.Load() == 0 || destroyed.Load() != created.Load() || r.registrations != 0 {
				t.Fatalf("创建 = %d，销毁 = %d，提前登记 = %d", created.Load(), destroyed.Load(), r.registrations)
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
	name       string
	route      int32
	proxy      *node.Proxy
	received   chan<- string
	starts     *atomic.Int32
	wantStarts int32
	actor      *node.Actor
}

func (s *routeService) Init(context.Context) error {
	if s.starts.Load() != 0 {
		return errors.New("绑定完成前 Node 已经启动")
	}
	s.proxy.AddRouteHandler(s.route, func(node.Context) { s.actor.Invoke(func() { s.received <- s.name }) }, node.AuthorizedRoute)
	s.proxy.AddHookListener(cluster.Close, func(*node.Proxy) {
		if s.actor != nil {
			s.actor.Destroy()
		}
	})
	return nil
}
func (s *routeService) Start(context.Context) error {
	if s.starts.Load() != s.wantStarts {
		return errors.New("服务启动时 Node 尚未就绪")
	}
	var err error
	s.actor, err = s.proxy.Spawn(func(*node.Actor, ...any) node.Processor { return &node.BaseProcessor{} },
		node.WithActorKind(s.name), node.WithActorID("1"), node.WithActorNonDispatch())
	return err
}
func (s *routeService) Stop(context.Context) error {
	if s.actor != nil {
		s.actor.Destroy()
	}
	return nil
}

// 本地注册夹具记录真实 Node 发布的路由和监听地址，不参与业务寻址。
type nodeRegistry struct {
	registry.Registry
	mu                             sync.Mutex
	instance                       registry.ServiceInstance
	instances                      map[string]registry.ServiceInstance
	registrations, deregistrations int
	members                        *rpcNodeRegistry
}

func (*nodeRegistry) Name() string { return "local-test" }
func (r *nodeRegistry) Register(_ context.Context, ins *registry.ServiceInstance) error {
	if ins.Kind == cluster.Node.String() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if ins.State == cluster.Work.String() {
			r.registrations++
		}
		r.instance = *ins
		r.instance.Routes = slices.Clone(ins.Routes)
		if r.instances == nil {
			r.instances = map[string]registry.ServiceInstance{}
		}
		r.instances[ins.Alias] = r.instance
		if r.members != nil {
			return r.members.Register(context.Background(), ins)
		}
	}
	return nil
}
func (r *nodeRegistry) Deregister(_ context.Context, ins *registry.ServiceInstance) error {
	if ins.Kind == cluster.Node.String() {
		r.mu.Lock()
		r.deregistrations++
		if r.members != nil {
			_ = r.members.Deregister(context.Background(), ins)
		}
		r.mu.Unlock()
	}
	return nil
}
func (r *nodeRegistry) Watch(ctx context.Context, kind string) (registry.Watcher, error) {
	r.mu.Lock()
	if r.members == nil {
		r.members = newRPCNodeRegistry()
		for _, ins := range r.instances {
			_ = r.members.Register(ctx, &ins)
		}
	}
	members := r.members
	r.mu.Unlock()
	return members.Watch(ctx, kind)
}

type noMembers struct{}

func (noMembers) Next() ([]*registry.ServiceInstance, error) { return nil, dueerr.ErrWatcherStopped }
func (noMembers) Stop() error                                { return nil }

type nodeLocator struct{ locate.Locator }

func (nodeLocator) Name() string { return "local-test" }
func (nodeLocator) Watch(context.Context, ...string) (locate.Watcher, error) {
	return noLocations{}, nil
}

type noLocations struct{}

func (noLocations) Next() ([]*locate.Event, error) { return nil, dueerr.ErrWatcherStopped }
func (noLocations) Stop() error                    { return nil }

// Node 已 Hang 但原 Close Hook 尚未结束时，服务 Flush 和依赖释放都必须等待。
func TestNodeCloseHookPrecedesFlush(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var hookDone atomic.Bool
	var destroyed atomic.Bool
	var proxy *node.Proxy
	registry := &nodeRegistry{}
	app, err := server.New(server.Config{AppID: "node-drain"}).Services(server.ServiceRegistration{
		Node: &server.NodeSpec{Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
			n := node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"), node.WithRegistry(registry), node.WithLocator(nodeLocator{}))
			proxy = n.Proxy()
			proxy.AddHookListener(cluster.Close, func(*node.Proxy) { close(entered); <-release; hookDone.Store(true) })
			proxy.AddHookListener(cluster.Destroy, func(*node.Proxy) { destroyed.Store(true) })
			return n, nil
		}},
		Spec: server.ServiceSpec{Name: "world", Requires: []server.CModID{server.CModNode}},
		Factory: func(server.Context) (server.Service, error) {
			return &nodeFlushService{flush: func() error {
				if !hookDone.Load() || destroyed.Load() {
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
	if proxy.GetState() != cluster.Hang || destroyed.Load() {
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
	if !destroyed.Load() {
		t.Fatal("排水完成后未 Destroy")
	}
}

type nodeFlushService struct{ flush func() error }

func (s *nodeFlushService) Init(context.Context) error  { return nil }
func (s *nodeFlushService) Flush(context.Context) error { return s.flush() }

// 不启用 tx Discovery 的原生 Node 也必须有独立身份，避免覆盖另一进程的 due 注册。
func TestNodeOnlyServersHaveDistinctIdentity(t *testing.T) {
	var ids []string
	for i := 0; i < 2; i++ {
		app, err := server.New(server.Config{AppID: "native-node"}).Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
			Node: &server.NodeSpec{Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
				ids = append(ids, id.ID)
				return node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"), node.WithRegistry(&nodeRegistry{}), node.WithLocator(nodeLocator{})), nil
			}},
			Factory: func(server.Context) (server.Service, error) { return initService{}, nil },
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

func (nodeLocator) UnbindGate(context.Context, int64, string) error { return nil }
