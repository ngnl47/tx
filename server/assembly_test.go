package server_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
	storageconfig "github.com/ngnl47/tx/storage/config"
)

type initService struct{ run func(server.Context) error }

func (s *initService) Init(ctx context.Context) error {
	if s.run != nil {
		return s.run(server.ServiceContext(ctx))
	}
	return nil
}

func registration(name string, svc server.Service, requires ...cmod.Requirement) server.ServiceRegistration {
	return server.ServiceRegistration{Spec: server.ServiceSpec{Name: name, Requires: requires}, Instance: svc}
}

// 模组在 Validate 时不能提前取得依赖，Start 时才允许借用。
type endpointProbe struct {
	CMods       struct{ RPC txrpc.Registrar }
	validateErr error
	endpoint    string
}

func (p *endpointProbe) Validate() error {
	if p.CMods.RPC != nil {
		return errors.New("预检提前借到了 RPC")
	}
	return p.validateErr
}

func (p *endpointProbe) Start(cmod.Context) error {
	p.endpoint = p.CMods.RPC.Endpoint()
	return nil
}

func (p *endpointProbe) definition() cmod.Registration {
	return cmod.Define(
		cmod.Spec{Name: "endpoint", Requires: []cmod.Requirement{cmod.Require("rpc")}},
		func(cmod.Unit) (*endpointProbe, error) { return p, nil },
	)
}

func TestAssemblyRejectsEarlyBorrow(t *testing.T) {
	failure := errors.New("预检失败")
	probe := &endpointProbe{validateErr: failure}
	project := server.Project{CMods: []cmod.Registration{probe.definition()}}
	app, err := project.New(server.Config{AppID: "preflight"}).Services(
		registration("gate", &initService{}, cmod.Require("endpoint")),
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), server.RunOptions{Services: []string{"gate"}, RPCListen: "invalid address"})
	if !errors.Is(err, failure) || probe.endpoint != "" || probe.CMods.RPC != nil {
		t.Fatalf("预检失败时提前使用了 RPC，错误 %v，端点 %q", err, probe.endpoint)
	}
}

type directRPCService struct {
	CMods    struct{ RPC txrpc.Registrar }
	endpoint string
}

func (s *directRPCService) Init(context.Context) error {
	s.endpoint = s.CMods.RPC.Endpoint()
	return nil
}

// Login 不需要监听。Gate 只有项目模组能访问 RPC，Notify 直接取得同一个监听地址。
func TestAssemblyOptionalRPCWithoutDiscovery(t *testing.T) {
	for _, names := range [][]string{{"login"}, {"gate"}, {"gate", "notify"}, {"notify", "gate"}} {
		t.Run(strings.Join(names, "+"), func(t *testing.T) {
			probe := &endpointProbe{}
			notify := &directRPCService{}
			project := server.Project{CMods: []cmod.Registration{probe.definition()}}
			listen := "invalid address"
			withGate := slices.Contains(names, "gate")
			if withGate {
				listen = "127.0.0.1:0"
			}
			app, err := project.New(server.Config{AppID: "optional-rpc"}).Services(
				registration("login", &initService{}),
				registration("gate", &initService{run: func(c server.Context) error {
					denied(t, "rpc", func() { c.CModRPC() })
					if probe.endpoint == "" || probe.endpoint == listen || probe.endpoint != c.Instance().Endpoint {
						t.Errorf("实际端点 %q，公布端点 %q", probe.endpoint, c.Instance().Endpoint)
					}
					return nil
				}}, cmod.Require("endpoint")),
				registration("notify", notify, cmod.Require("rpc")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err := app.Start(t.Context(), server.RunOptions{Services: names, RPCListen: listen}); err != nil {
				t.Fatal(err)
			}
			if err := app.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if (probe.endpoint != "") != withGate {
				t.Fatalf("模组取得的 RPC 端点 %q", probe.endpoint)
			}
			if slices.Contains(names, "notify") {
				if notify.endpoint != probe.endpoint {
					t.Fatalf("服务取得的 RPC 端点 %q，模组取得 %q", notify.endpoint, probe.endpoint)
				}
			} else if notify.CMods.RPC != nil {
				t.Fatal("未选服务取得了 RPC")
			}
		})
	}
}

type loginProbe struct {
	CMods     struct{ SessionID server.SessionIDAllocator }
	t         *testing.T
	published string
}

func (s *loginProbe) Init(ctx context.Context) error {
	c := server.ServiceContext(ctx)
	s.published = c.Instance().Endpoint
	denied(s.t, "discovery", func() { c.CModDiscovery() })
	denied(s.t, "rpc", func() { c.CModRPC() })
	return nil
}

// 同名项目资源按服务独立登记，各自只取得直接依赖。
// 只有已选的 RPC 才能为发现登记提供监听地址，发号的间接依赖不能授予目录访问权。
func TestAssemblyOptionalRPCAndInstanceGrants(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("需要隔离的 etcd")
	}
	for _, withRPC := range []bool{false, true} {
		names := []string{"login"}
		listen, endpointHint := "invalid address", "127.0.0.1:9102"
		if withRPC {
			names = append(names, "gate")
			listen, endpointHint = "127.0.0.1:0", ""
		}
		t.Run(strings.Join(names, "+"), func(t *testing.T) {
			cfg := server.Config{AppID: "assembly"}
			cfg.Discovery.Etcd = discovery.EtcdConfig{LeaseTTL: 5 * time.Second, Endpoints: []string{endpoint}, Prefix: "/tx/tests/assembly/" + rand.Text()}
			owners := 0
			login, gate := &loginProbe{t: t}, &endpointProbe{}
			project := server.Project{CMods: []cmod.Registration{
				gate.definition(),
				cmod.Define(cmod.Spec{Name: "probe"}, func(cmod.Unit) (*projectStart, error) {
					return &projectStart{run: func(cmod.Context) error { owners++; return nil }}, nil
				}),
			}}
			app, err := project.New(cfg).Services(
				registration("login", login, cmod.Require("session-id"), cmod.Require("probe")),
				registration("gate", &initService{}, cmod.Require("endpoint"), cmod.Require("probe")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err := app.Start(t.Context(), server.RunOptions{Services: names, RPCListen: listen, InstanceEndpoint: endpointHint}); err != nil {
				t.Fatal(err)
			}
			if id, err := login.CMods.SessionID.AllocateSessionID(t.Context()); err != nil || id <= 0 {
				t.Errorf("就绪后发号 = %d，错误 %v", id, err)
			}
			if err := app.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			published, borrowed := login.published, gate.endpoint
			want := endpointHint
			if withRPC {
				want = borrowed
			}
			if owners != len(names) || published != want || (borrowed != "") != withRPC {
				t.Fatalf("项目组件启动 %d 次，RPC 借用 %q，发现登记 %q", owners, borrowed, published)
			}
		})
	}
}

func denied(t *testing.T, capability string, call func()) {
	t.Helper()
	defer func() {
		err, ok := recover().(error)
		if !ok || !strings.Contains(err.Error(), capability) {
			t.Fatalf("应拒绝借用 %q，实际错误 %v", capability, err)
		}
	}()
	call()
}

type redisProbe struct {
	CMods struct{ Redis server.RedisStorage }
}

func (p *redisProbe) Start(c cmod.Context) error {
	client, err := p.CMods.Redis.Clients().Client("main")
	if err != nil {
		return err
	}
	return client.Ping(c).Err()
}

// 先装配无权服务，再由后选服务启用 Redis。Service、任务和动态 Provider 必须共享授权范围。
func TestAssemblyDynamicGrantIsLocal(t *testing.T) {
	uri := os.Getenv("TX_ST2_REDIS_URI")
	if uri == "" {
		t.Skip("需要隔离的数据 Redis")
	}
	cfg := server.Config{AppID: "assembly"}
	cfg.Runtime.Health = server.HealthConfig{Interval: time.Hour, Timeout: time.Second}
	cfg.Storage.Redis = storageconfig.NewRedisConfig(map[string]string{"main": uri})
	noStorage := registration("first", &initService{run: func(c server.Context) error {
		denied(t, "storage", func() { c.Storage() })
		denied(t, "redis", func() { c.CModRedisStorage() })
		denied(t, "redis", func() { c.Runtime().RequireStorage(meta.StorageModeRedis) })
		return nil
	}})
	var fromTask txruntime.Provider
	probe := &redisProbe{}
	project := server.Project{CMods: []cmod.Registration{cmod.Define(
		cmod.Spec{Name: "probe", Requires: []cmod.Requirement{cmod.Require("redis-storage")}},
		func(cmod.Unit) (*redisProbe, error) { return probe, nil },
	)}}
	store := registration("data", &initService{run: func(c server.Context) error {
		p := c.Runtime()
		p.RequireStorage(meta.StorageModeRedis)
		denied(t, "fusion", func() { p.RequireStorage(meta.StorageModeFusion) })
		seen := make(chan txruntime.Provider, 1)
		if err := c.Tasks().Go(func(ctx context.Context) { seen <- txruntime.ProviderFrom(ctx) }); err != nil {
			return err
		}
		fromTask = <-seen
		if fromTask != p {
			return errors.New("服务与后台任务的授权视图不同")
		}
		return nil
	}}, cmod.Require("probe"), cmod.Require("redis-storage"))
	app, err := project.New(cfg).Services(noStorage, store).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), server.RunOptions{Services: []string{"first", "data"}}); err != nil {
		t.Fatal(err)
	}
	if err := app.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	denied(t, "closed", func() { probe.CMods.Redis.Clients().Client("main") })
	denied(t, "closed", func() { fromTask.RequireStorage(meta.StorageModeRedis) })
}
