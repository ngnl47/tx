package gate_test

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/gate"
)

func gateConfig(t *testing.T, slots int) cluster.Config {
	t.Helper()
	etcd, redis := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || redis == "" {
		t.Skip("需要独占 etcd 和 Redis")
	}
	return cluster.Config{
		Endpoints: []string{etcd}, Namespace: "tx-gate-" + rand.Text(), RedisURL: "redis://" + redis + "/13",
		BufferBytes: 1 << 20, ConnectionsPerTarget: slots,
	}
}

// Gate 内部 OneWay 按部署配置公布地址，玩家 WebSocket 仍使用独立监听。
func TestGateDeploymentAddress(t *testing.T) {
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
	t.Setenv("TX_CLUSTER_CONFIG", path)
	// Gate 只发送上行和事件。六槽放得下最大上行，不能因下行组播的额外开销被拒绝。
	owner, err := gateConfig(t, 6).Open(ctx)
	check(err)
	defer func() { check(owner.Close()) }()
	t.Setenv("TX_CLUSTER_CONFIG", "")
	g, err := gate.New(gate.Options{ID: "gate", Listen: "127.0.0.1:0", OneWay: owner.OneWay, Locator: owner.Locations})
	check(err)
	check(g.Start(ctx))
	defer func() { check(g.Close()) }()
	members, err := owner.Members(ctx, cluster.Gate)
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

func TestGateRejectsUndersizedUplinkSlot(t *testing.T) {
	// 八槽时每槽恰好 1 MiB，不能省略上行固定头和客户端头的占用。
	r, err := gateConfig(t, 8).Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	g, err := gate.New(gate.Options{ID: "gate", Listen: "127.0.0.1:0", OneWay: r.OneWay, Locator: r.Locations})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if err = g.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "Gate → Node") || !strings.Contains(err.Error(), "connectionsPerTarget=8") {
		t.Fatalf("预期按实例参数拒绝上行，实际 %v", err)
	}
}
