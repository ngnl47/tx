package framework

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/modules/discovery"
)

func TestDiscoveryCModDoesNotRequireManualInstanceID(t *testing.T) {
	server := &Server{config: Config{AppID: "txgame", Discovery: validDiscoveryConfig()}}
	mod := server.discoveryCMod(nil)
	validator, ok := mod.(CModValidator)
	if !ok {
		t.Fatal("discovery CMod does not implement CModValidator")
	}
	if err := validator.Validate(newCModContext(server)); err != nil {
		t.Fatalf("validate = %v", err)
	}
}

func validDiscoveryConfig() DiscoveryConfig {
	return DiscoveryConfig{Etcd: discovery.EtcdConfig{
		Endpoints:   []string{"127.0.0.1:2379"},
		LeaseTTL:    time.Second,
		DialTimeout: time.Second,
	}}
}

func TestDiscoveryAutomaticIdentityWithEtcd(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	prefix := fmt.Sprintf("/tx/tests/framework-identity-%d", time.Now().UnixNano())
	first := newDiscoveryIdentityTestServer(t, endpoint, prefix, "127.0.0.1:9101", testService{spec: Spec{Name: "game", Direct: []CModID{CModDiscovery}}})
	second := newDiscoveryIdentityTestServer(t, endpoint, prefix, "127.0.0.1:9102", testService{spec: Spec{Name: "game", Direct: []CModID{CModDiscovery}}})
	if err := first.Start(t.Context(), RunOptions{Services: []string{"game"}, InstanceEndpoint: "127.0.0.1:9101"}); err != nil {
		t.Fatalf("start first server: %v", err)
	}
	t.Cleanup(func() { _ = first.Stop(context.Background()) })
	if err := second.Start(t.Context(), RunOptions{Services: []string{"game"}, InstanceEndpoint: "127.0.0.1:9102"}); err != nil {
		t.Fatalf("start second server: %v", err)
	}
	t.Cleanup(func() { _ = second.Stop(context.Background()) })
	firstID := first.Context().Instance().ID
	secondID := second.Context().Instance().ID
	if firstID == "" || secondID == "" || firstID == secondID {
		t.Fatalf("automatic InstanceID values = %q, %q", firstID, secondID)
	}
	// 旧实例退出不能撤下新实例的来源，最后一个实例退出后不再暴露健康读数。
	if err := first.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	scrape := func() string {
		w := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	if body := scrape(); !strings.Contains(body, "tx_discovery_snapshot_ready 1\n") || !strings.Contains(body, "tx_discovery_watch_errors_total ") {
		t.Error("新实例的发现快照或 Watch 计数缺失")
	}
	if err := second.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(scrape(), "tx_discovery_") {
		t.Error("关闭后仍暴露发现读数")
	}
}

func TestDiscoveryPublishesDistinctServiceIdentitiesWithEtcd(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_ETCD_ENDPOINT to run the etcd integration test")
	}
	var firstID, secondID string
	server := newDiscoveryIdentityTestServer(t, endpoint, fmt.Sprintf("/tx/tests/framework-shared-identity-%d", time.Now().UnixNano()), "127.0.0.1:9103",
		testService{
			spec: Spec{Name: "game", Direct: []CModID{CModDiscovery}},
			start: func(ctx Context) error {
				firstID = ctx.Instance().ID
				return nil
			},
		},
		testService{
			spec: Spec{Name: "login", Direct: []CModID{CModDiscovery}},
			start: func(ctx Context) error {
				secondID = ctx.Instance().ID
				return nil
			},
		},
	)
	var observed string
	var calls int
	options := RunOptions{Services: []string{"game", "login"}, InstanceEndpoint: "127.0.0.1:9103"}
	options.ObserveInstance = func(id string, services []string) error {
		calls++
		observed = id
		if !slices.Equal(services, options.Services) || firstID != "" || secondID != "" {
			t.Errorf("观测时服务清单或启动顺序错误 %v", services)
		}
		services[0] = "mutated"
		return nil
	}
	if err := server.Start(t.Context(), options); err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop(context.Background()) })
	if calls != 1 || observed == "" || observed == firstID || observed == secondID || firstID == secondID || firstID == "" || secondID == "" {
		t.Fatalf("观测 %d 次，实例 ID 分别为 %q, %q, %q", calls, observed, firstID, secondID)
	}
	if !slices.Equal(server.Context().Instance().Services, []string{"game", "login"}) {
		t.Error("观测回调修改了已登记的服务清单")
	}
}

func TestDiscoveryObservationFailureRollsBack(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 TX_ETCD_ENDPOINT 运行真实服务发现测试")
	}
	failure := errors.New("观测启动失败")
	server := newDiscoveryIdentityTestServer(t, endpoint, fmt.Sprintf("/tx/tests/framework-observe-%d", time.Now().UnixNano()), "127.0.0.1:9104",
		testService{spec: Spec{Name: "game", Direct: []CModID{CModDiscovery}}, start: func(Context) error {
			t.Error("观测失败后仍启动服务")
			return nil
		}})
	err := server.Start(t.Context(), RunOptions{Services: []string{"game"}, InstanceEndpoint: "127.0.0.1:9104",
		ObserveInstance: func(string, []string) error { return failure }})
	if !errors.Is(err, failure) || server.Context() != nil || server.discovery != nil {
		t.Fatalf("启动失败未回滚 %v", err)
	}
}

func newDiscoveryIdentityTestServer(t *testing.T, endpoint, prefix, instanceEndpoint string, services ...Service) *Server {
	t.Helper()
	server, err := New(
		Config{AppID: "txgame", Discovery: DiscoveryConfig{Etcd: discovery.EtcdConfig{
			Endpoints:   []string{endpoint},
			Prefix:      prefix,
			LeaseTTL:    2 * time.Second,
			DialTimeout: time.Second,
		}}},
		WithService(services...),
	)
	if err != nil {
		t.Fatalf("new server for %s: %v", instanceEndpoint, err)
	}
	return server
}
