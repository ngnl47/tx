package server_test

import (
	"context"
	"crypto/rand"
	"net"
	"os"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/gate"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/server"
	"github.com/redis/go-redis/v9"
)

// 直接使用迁入的成员登记和定位。观察者独立读权威结果，不依赖 Watch 的到达时机。
type testNetwork struct {
	*cluster.Owner
	config cluster.Config
}

func testClusterConfig(t testing.TB) cluster.Config {
	t.Helper()
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	cfg := cluster.Config{Namespace: "tx-host-" + rand.Text(), Endpoints: []string{etcd}, RedisURL: "redis://" + addr + "/13", BufferBytes: 1 << 20}
	t.Cleanup(func() { clearTestCluster(t, cfg) })
	return cfg
}

// 正常退出标记没有 TTL。仅清理当前测试随机命名空间中的退出标记和位置记录。
func clearTestCluster(t testing.TB, cfg cluster.Config) {
	t.Helper()
	opt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(opt)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	it := client.Scan(ctx, 0, cfg.Namespace+"*", 100).Iterator()
	for it.Next(ctx) {
		if err := client.Del(ctx, it.Val()).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
}

func openNetwork(t testing.TB) *testNetwork {
	t.Helper()
	return newTestNetwork(t, testClusterConfig(t))
}

func openUnaryNetwork(t testing.TB) *testNetwork {
	t.Helper()
	cfg := testClusterConfig(t)
	cfg.DirectoryPrefix = "/" + cfg.Namespace + "/instances"
	return newTestNetwork(t, cfg)
}

func (r *testNetwork) configFor(name string) server.Config {
	cfg := server.Config{AppID: name, Cluster: r.config}
	if r.config.DirectoryPrefix != "" {
		cfg.Discovery.Etcd = discovery.EtcdConfig{Endpoints: r.config.Endpoints, Prefix: r.config.DirectoryPrefix, LeaseTTL: 5 * time.Second}
	}
	return cfg
}

func newTestNetwork(t testing.TB, cfg cluster.Config) *testNetwork {
	t.Helper()
	o, err := cfg.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := o.Close(); err != nil {
			t.Error(err)
		}
	})
	return &testNetwork{o, cfg}
}

// 独立工具在 Gate 发布 draining 后、通信 Hang 前读取权威记录，仍可定向但不得新扇出。
func TestObserverMatchesManagedProjection(t *testing.T) {
	cfg := testClusterConfig(t)
	cfg.DirectoryPrefix = "/" + cfg.Namespace + "/instances"
	start, cancelStart := context.WithCancel(t.Context())
	observer, err := cfg.Open(start)
	cancelStart()
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	rt, err := discovery.NewRuntime(ctx, discovery.EtcdConfig{Endpoints: cfg.Endpoints, Prefix: cfg.DirectoryPrefix, LeaseTTL: 5 * time.Second}, "app", discovery.Instance{Services: []string{"gate"}, Status: discovery.StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(ctx)
	entries := make([]discovery.Publication, 0, 2)
	for _, id := range []string{"data", "unary"} {
		p := discovery.Publication{Instance: discovery.Instance{ID: id, Services: []string{"gate"}, ProcessID: rt.Identity().InstanceID, Endpoint: "host:3000"},
			Member: cluster.ServiceInstance{ID: id, Kind: "gate", State: "work", Alias: "gate"}}
		if id == "data" {
			p.Member.Endpoint = "oneway://host:4000"
		}
		entries = append(entries, p)
	}
	if _, _, err = rt.Publish(ctx, entries); err != nil {
		t.Fatal(err)
	}
	check := func(want string) {
		t.Helper()
		got, err := observer.Members(ctx, cluster.Gate)
		if err != nil || len(got) != 1 || got[0].ID != "data" || got[0].State != want {
			for _, m := range got {
				t.Logf("独立读取 %+v", m)
			}
			t.Fatalf("期望仅保留带单向端点的 Gate，状态为 %s，错误 %v", want, err)
		}
	}
	check("work")
	if err = rt.MarkDraining(ctx); err != nil {
		t.Fatal(err)
	}
	check("hang")
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := observer.Members(ctx, cluster.Gate); err != nil || len(got) != 0 {
		t.Fatalf("撤租后仍有成员 %v，错误 %v", got, err)
	}
}

func (r *testNetwork) members(t testing.TB) []*cluster.ServiceInstance {
	t.Helper()
	list, err := r.Members(context.Background(), cluster.Node)
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// 使用独立 Gate 服务，按被测应用的实际发现目录订阅 Node。
type tcpGate struct {
	*gate.Gate
	listener *network.Server
	uid      int64
	id       string
	ready    chan error
}

func (g *tcpGate) Init(ctx context.Context) error {
	view := server.ServiceContext(ctx)
	r := view.CModOneWay()
	g.id = view.Instance().ID
	g.listener = &network.Server{Protocol: network.TCP, Address: "127.0.0.1:0", Options: network.Options{Codec: core.Codec(r)}}
	g.Gate = gate.New(gate.Options{ID: g.id, Members: core.Members(r), Locator: core.Locator(view.CModLocator()), OneWay: core.OneWay(r),
		Server: g.listener, Address: "127.0.0.1:0", Hooks: gate.Hooks{Connect: func(c *network.Conn) { g.ready <- c.Bind(g.uid) }}})
	return nil
}
func (g *tcpGate) Drain(ctx context.Context) error { return g.Shutdown(ctx) }
func (g *tcpGate) Stop(ctx context.Context) error  { return g.Shutdown(ctx) }

type gateWire struct {
	id string
	net.Conn
	codec *packet.Codec
}

func nativeGateClient(t *testing.T, ctx context.Context, id string, uid int64, r *testNetwork) *gateWire {
	t.Helper()
	g := &tcpGate{uid: uid, ready: make(chan error, 1)}
	deps := []cmod.Requirement{cmod.Require("locator"), cmod.Require("oneway")}
	if r.config.DirectoryPrefix != "" {
		deps = append(deps, cmod.Require("discovery"))
	}
	app, err := server.New(r.configFor(id)).Services(registration("gate", g, deps...)).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(ctx, server.RunOptions{Services: []string{"gate"}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	c, err := net.DialTimeout("tcp", g.listener.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	select {
	case err := <-g.ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return &gateWire{g.id, c, g.listener.Codec}
}
func sendNativeFrame(t *testing.T, c *gateWire, route int32, body []byte) {
	t.Helper()
	b, err := (link.Message{Route: route, Data: body}).Pack(c.codec)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if _, err = c.Write(b.Bytes()); err != nil {
		t.Fatal(err)
	}
}
