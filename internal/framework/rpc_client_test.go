package framework

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport/grpctarget"
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	txruntime "github.com/ngnl47/tx/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

type instanceQuery struct {
	pb.UnimplementedLoadBalancerStatsServiceServer
	expected         txruntime.Provider
	entered, release chan struct{}
}

func (s *instanceQuery) GetClientStats(ctx context.Context, req *pb.LoadBalancerStatsRequest) (*pb.LoadBalancerStatsResponse, error) {
	if txruntime.ProviderFrom(ctx) != s.expected {
		return nil, fmt.Errorf("实例 RPC 未使用登记服务的 Provider")
	}
	if req.NumRpcs == 2 {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &pb.LoadBalancerStatsResponse{RpcsByPeer: map[string]int32{"query": req.NumRpcs}}, nil
}

// 独立客户端在首次定向时直接使用本批端点，不借用 Actor 初始化或业务存储。
func TestRegisteredControlEndpointWithoutActor(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 TX_ETCD_ENDPOINT 验证普通实例 RPC 装配")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	service := testService{
		spec: Spec{Name: "query", Direct: []CModID{CModRPC, CModDiscovery}},
		start: func(runtime Context) error {
			return runtime.RPC().Register(func(registrar grpc.ServiceRegistrar) error {
				pb.RegisterLoadBalancerStatsServiceServer(registrar, &instanceQuery{expected: runtime.RuntimeAccess(), entered: entered, release: release})
				return nil
			})
		},
	}
	var outbound txrpc.Client
	caller := testService{spec: Spec{Name: "caller", Direct: []CModID{CModRPCClient}}, start: func(runtime Context) error {
		outbound = runtime.RPCClient()
		if outbound == nil || runtime.RPC() != nil || runtime.Instance().Endpoint != "" {
			return errors.New("纯出站装配错误")
		}
		return nil
	}}
	app, err := New(Config{AppID: "rpc-client-test", Discovery: DiscoveryConfig{Etcd: discovery.EtcdConfig{
		Endpoints: []string{endpoint}, Prefix: fmt.Sprintf("/tx/tests/rpc-client-%d", time.Now().UnixNano()), LeaseTTL: time.Second, DialTimeout: time.Second,
	}}}, WithService(caller, service))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := app.Start(ctx, RunOptions{Services: []string{"caller", "query"}, RPCListen: "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
	if app.Context().Storage() != nil {
		t.Fatal("普通 RPC 不应创建 Actor 或存储")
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
	direct := pb.NewLoadBalancerStatsServiceClient(conn)
	targeted := grpctarget.WithInstance(ctx, instance.ID)
	for _, invalid := range []context.Context{ctx, grpctarget.WithInstance(ctx, instance.ProcessID), grpctarget.WithInstance(targeted, instance.ID)} {
		if _, err := direct.GetClientStats(invalid, &pb.LoadBalancerStatsRequest{}); status.Code(err) != codes.Unavailable {
			t.Fatalf("错误目标被接纳 %v", err)
		}
	}
	client := pb.NewLoadBalancerStatsServiceClient(outbound.Target(instance.ID))
	if reply, err := client.GetClientStats(ctx, &pb.LoadBalancerStatsRequest{NumRpcs: 1}); err != nil || reply.GetRpcsByPeer()["query"] != 1 {
		t.Fatalf("首调失败 %v %v", reply, err)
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
	go func() { _, e := client.GetClientStats(ctx, &pb.LoadBalancerStatsRequest{NumRpcs: 2}); done <- e }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, leave := context.WithTimeout(ctx, 100*time.Millisecond)
	err = app.Drain(short)
	leave()
	_, denied := direct.GetClientStats(targeted, &pb.LoadBalancerStatsRequest{})
	close(release)
	if status.Code(denied) != codes.Unavailable {
		t.Fatalf("排水后仍接受新工作 %v", denied)
	}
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
	if _, err := client.GetClientStats(ctx, &pb.LoadBalancerStatsRequest{}); !errors.Is(err, txrpc.ErrClientClosed) {
		t.Fatal("关停后仍接受调用")
	}
}

// 监听已开始，但整批服务没有提交，定向调用也不能在启动失败前产生副作用。
func TestRPCBeforePublicationRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var instance discovery.Instance
	sentinel := errors.New("启动失败")
	service := phasedService{testService: testService{spec: Spec{Name: "query", Direct: []CModID{CModRPC}}},
		initHook: func(runtime Context) error {
			instance = runtime.Instance()
			return runtime.RPC().Register(func(r grpc.ServiceRegistrar) error {
				pb.RegisterLoadBalancerStatsServiceServer(r, &instanceQuery{expected: runtime.RuntimeAccess()})
				return nil
			})
		},
		startHook: func(context.Context) error {
			conn, err := grpc.NewClient(instance.Endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			client := pb.NewLoadBalancerStatsServiceClient(conn)
			_, err = client.GetClientStats(grpctarget.WithInstance(ctx, instance.ID), &pb.LoadBalancerStatsRequest{})
			if status.Code(err) != codes.Unavailable {
				return fmt.Errorf("公布前未拒绝请求 %v", err)
			}
			return sentinel
		},
	}
	app, err := New(Config{AppID: "rollback"}, WithService(service))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(ctx, RunOptions{Services: []string{"query"}}); !errors.Is(err, sentinel) {
		t.Fatalf("未保留启动错误 %v", err)
	}
	ln, err := net.Listen("tcp", instance.Endpoint)
	if err != nil {
		t.Fatalf("启动失败后未释放端口 %v", err)
	}
	ln.Close()
}

// 调用方的本地准入已封闭。排水钩子仍可首次建连，向另一个健康宿主提交收尾请求。
func TestUnaryOutboundDuringDrain(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 TX_ETCD_ENDPOINT 验证跨宿主排水")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := Config{AppID: "drain", Discovery: DiscoveryConfig{Etcd: discovery.EtcdConfig{
		Endpoints: []string{endpoint}, Prefix: fmt.Sprintf("/tx/tests/rpc-drain-%d", time.Now().UnixNano()), LeaseTTL: 5 * time.Second,
	}}}
	start := func(service testService) *Server {
		t.Helper()
		app, err := New(cfg, WithService(service))
		if err != nil {
			t.Fatal(err)
		}
		if err = app.Start(ctx, RunOptions{Services: []string{service.spec.Name}}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := app.Stop(context.Background()); err != nil {
				t.Error(err)
			}
		})
		return app
	}
	var id string
	start(testService{spec: Spec{Name: "query", Direct: []CModID{CModRPC, CModDiscovery}}, start: func(view Context) error {
		id = view.Instance().ID
		return view.RPC().Register(func(r grpc.ServiceRegistrar) error {
			pb.RegisterLoadBalancerStatsServiceServer(r, &instanceQuery{expected: view.RuntimeAccess()})
			return nil
		})
	}})
	var client pb.LoadBalancerStatsServiceClient
	var received int32
	caller := start(testService{
		spec: Spec{Name: "worker", Direct: []CModID{CModRPCClient}},
		start: func(view Context) error {
			client = pb.NewLoadBalancerStatsServiceClient(view.RPCClient().Target(id))
			return nil
		},
		drain: func(ctx context.Context) error {
			reply, err := client.GetClientStats(ctx, &pb.LoadBalancerStatsRequest{NumRpcs: 9})
			received = reply.GetRpcsByPeer()["query"]
			return err
		},
	})
	if err := caller.Drain(ctx); err != nil || received != 9 {
		t.Fatalf("在途收尾请求结果 %d，错误 %v", received, err)
	}
	if _, err := client.GetClientStats(ctx, &pb.LoadBalancerStatsRequest{}); !errors.Is(err, txrpc.ErrClientClosed) {
		t.Fatalf("Drained 后仍借出连接 %v", err)
	}
}

func TestDuplicateInstanceRPCEndpoints(t *testing.T) {
	endpoint := os.Getenv("TX_ETCD_ENDPOINT")
	if endpoint == "" {
		t.Skip("设置 TX_ETCD_ENDPOINT 验证公布冲突")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	service := func(name string) testService {
		return testService{spec: Spec{Name: name, Direct: []CModID{CModRPC, CModDiscovery}}}
	}
	app, err := New(Config{AppID: "duplicate", Discovery: DiscoveryConfig{Etcd: discovery.EtcdConfig{
		Endpoints: []string{endpoint}, Prefix: fmt.Sprintf("/tx/tests/rpc-duplicate-%d", time.Now().UnixNano()), LeaseTTL: 5 * time.Second,
	}}}, WithService(service("first"), service("second")))
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(ctx, RunOptions{Services: []string{"first", "second"}, RPCListen: "127.0.0.1:0", InstanceEndpoint: "127.0.0.1:8901"})
	if err == nil {
		_ = app.Stop(ctx)
	}
	if err == nil || !strings.Contains(err.Error(), "RPC 公布地址重复") {
		t.Fatalf("重复地址未阻止公布 %v", err)
	}
}
