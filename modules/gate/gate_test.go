package gate_test

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/gate"
)

// Gate 内部 DRPC 按部署配置公布地址，玩家 WebSocket 仍使用独立监听。
func TestGateDeploymentAddress(t *testing.T) {
	etcd, redis := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || redis == "" {
		t.Skip("需要独占 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "etc.toml")
	check(os.WriteFile(path, []byte("[cluster.gate]\naddr = \"localhost:0\"\n"), 0600))
	t.Setenv("DUE_ETC", path)
	cfg := cluster.Config{Endpoints: []string{etcd}, Namespace: "tx-gate-" + rand.Text(), RedisURL: "redis://" + redis + "/13", BufferBytes: 1024}
	owner, err := cfg.Open(ctx)
	check(err)
	defer func() { check(owner.Close()) }()
	t.Setenv("DUE_ETC", "")
	g, err := gate.New(gate.Options{ID: "gate", Listen: "127.0.0.1:0", Resources: owner.Resources})
	check(err)
	check(g.Start(ctx))
	defer func() { check(g.Close()) }()
	members, err := owner.Registry.Services(ctx, cluster.Gate)
	check(err)
	if len(members) != 1 {
		t.Fatalf("Gate 登记数量=%d", len(members))
	}
	endpoint, err := url.Parse(members[0].Endpoint)
	check(err)
	if endpoint.Hostname() != "localhost" || endpoint.Port() == "" || endpoint.Port() == "0" || endpoint.Host == g.Addr() {
		t.Fatalf("内部登记=%s，玩家接入=%s", endpoint, g.Addr())
	}
}
