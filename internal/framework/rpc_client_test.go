package framework

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/discovery"
	txruntime "github.com/ngnl47/tx/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type instanceHealth struct {
	*health.Server
	expected         txruntime.Provider
	entered, release chan struct{}
}

func (s *instanceHealth) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	if txruntime.ProviderFrom(ctx) != s.expected {
		return nil, fmt.Errorf("共享 RPC 未使用登记服务的 Provider")
	}
	if req.Service == "blocked" {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		req = &healthpb.HealthCheckRequest{}
	}
	return s.Server.Check(ctx, req)
}

// 进程级协议只需 RPC 和 Discovery，不借用 Actor 初始化或业务存储。
func TestRegisteredControlEndpointWithoutActor(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 TX_ETCD_ENDPOINT 验证普通进程 RPC 装配")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	service := testService{
		spec: Spec{Name: "query", Direct: []CModID{CModRPC, CModDiscovery}},
		start: func(runtime Context) error {
			return runtime.RPC().Register(func(registrar grpc.ServiceRegistrar) error {
				healthpb.RegisterHealthServer(registrar, &instanceHealth{Server: health.NewServer(), expected: runtime.RuntimeAccess(), entered: entered, release: release})
				return nil
			})
		},
	}
	app, err := New(Config{AppID: "rpc-client-test", Discovery: DiscoveryConfig{Etcd: discovery.EtcdConfig{
		Endpoints: []string{endpoint}, Prefix: fmt.Sprintf("/tx/tests/rpc-client-%d", time.Now().UnixNano()), LeaseTTL: time.Second, DialTimeout: time.Second,
	}}}, WithService(service))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := app.Start(ctx, RunOptions{Services: []string{"query"}, RPCListen: "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
	if app.Context().Storage() != nil {
		t.Fatal("普通 RPC 不应创建 Actor 或存储")
	}
	for len(app.Context().Directory().RunningInstances("query")) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	instance, ok := app.Context().Directory().NextInstance("query")
	if !ok {
		t.Fatal("缺少已就绪的控制端点")
	}
	conn, err := grpc.NewClient(instance.Endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := healthpb.NewHealthClient(conn)
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	// 让请求跨越排水边界，直接读取 etcd，不使用本地 Watch 作为交接证明。
	key := app.config.Discovery.Etcd.Prefix + "/instances/" + instance.ID
	checkMember := func(want bool) {
		t.Helper()
		if _, found, err := app.discovery.client.Get(ctx, key); err != nil || found != want {
			t.Fatalf("进程业务登记 found=%v want=%v err=%v", found, want, err)
		}
	}
	checkMember(true)
	done := make(chan error, 1)
	go func() { _, e := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "blocked"}); done <- e }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, leave := context.WithTimeout(ctx, 100*time.Millisecond)
	err = app.Drain(short)
	leave()
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("在途请求未结束就完成交接 %v", err)
	}
	if err = <-done; err != nil {
		t.Fatalf("排水打断已接纳的响应 %v", err)
	}
	checkMember(true)
	if err = app.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	checkMember(false)
	if err := app.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err == nil {
		t.Fatal("关停后仍接受调用")
	}
}
