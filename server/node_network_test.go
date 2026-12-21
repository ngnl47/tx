package server_test

import (
	"context"
	"crypto/rand"
	"net"
	"os"
	"testing"
	"time"

	core "github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/gate"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/redis/go-redis/v9"
)

// 直接使用迁入的成员登记、定位和 Mesh。观察者独立读权威结果，不依赖 Watch 的到达时机。
type testNetwork struct {
	*cluster.Owner
	config cluster.Config
}

func testClusterConfig(t testing.TB) cluster.Config {
	t.Helper()
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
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
	cfg := testClusterConfig(t)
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

func (r *testNetwork) members(t testing.TB) []*cluster.ServiceInstance {
	t.Helper()
	list, err := r.Registry.Services(context.Background(), cluster.Node)
	if err != nil {
		t.Fatal(err)
	}
	return list
}

type gateWire struct {
	net.Conn
	codec *packet.Codec
}

func nativeGateClient(t *testing.T, ctx context.Context, id string, uid int64, r *testNetwork) *gateWire {
	t.Helper()
	// Gate 通过 Watch 读成员。不要让它的缓存参与 Stop 返回后的权威注销断言。
	members, err := registry.Open(r.config.Endpoints, r.config.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := members.Close(); err != nil {
			t.Error(err)
		}
	})
	ready := make(chan error, 1)
	codec := core.Codec(r.Resources)
	listener := &network.Server{Protocol: network.TCP, Address: "127.0.0.1:0", Options: network.Options{Codec: codec}}
	g := gate.New(gate.Options{ID: id, Registry: members, Locator: core.Locator(r.Resources),
		Server: listener, Address: "127.0.0.1:0", Hooks: gate.Hooks{Connect: func(c *network.Conn) { ready <- c.Bind(uid) }}})
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := g.Close(); err != nil {
			t.Error(err)
		}
	})
	c, err := net.DialTimeout("tcp", listener.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return &gateWire{c, codec}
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
