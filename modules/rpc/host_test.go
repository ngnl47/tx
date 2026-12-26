package rpc

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	grpc_testing "google.golang.org/grpc/interop/grpc_testing"
)

type hostQuery struct {
	grpc_testing.UnimplementedLoadBalancerStatsServiceServer
}

func (hostQuery) GetClientStats(_ context.Context, req *grpc_testing.LoadBalancerStatsRequest) (*grpc_testing.LoadBalancerStatsResponse, error) {
	return &grpc_testing.LoadBalancerStatsResponse{RpcsByPeer: map[string]int32{"probe": req.NumRpcs}}, nil
}

type hostProbe struct {
	grpc_testing.UnimplementedReconnectServiceServer
}

func (hostProbe) Start(context.Context, *grpc_testing.ReconnectParams) (*grpc_testing.Empty, error) {
	return &grpc_testing.Empty{}, nil
}

func TestHostRegistrationDoesNotExposeServerLifecycle(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	host := &Host{server: server}
	if err := host.Register(func(registrar grpc.ServiceRegistrar) error {
		if _, ok := registrar.(interface{ Stop() }); ok {
			t.Fatal("协议注册入口暴露服务器 Stop")
		}
		if _, ok := registrar.(interface{ GracefulStop() }); ok {
			t.Fatal("协议注册入口暴露服务器 GracefulStop")
		}
		grpc_testing.RegisterLoadBalancerStatsServiceServer(registrar, hostQuery{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := server.GetServiceInfo()[grpc_testing.LoadBalancerStatsService_ServiceDesc.ServiceName]; !ok {
		t.Fatal("受限注册入口未注册协议")
	}
}

func TestHostRegistrationRollback(t *testing.T) {
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer host.Stop(context.Background())
	injected := errors.New("拒绝登记")
	err = host.Register(func(r grpc.ServiceRegistrar) error {
		grpc_testing.RegisterLoadBalancerStatsServiceServer(r, hostQuery{})
		return injected
	})
	if !errors.Is(err, injected) || len(host.server.GetServiceInfo()) != 0 {
		t.Fatalf("回调失败后未撤销整批登记，err=%v", err)
	}
	// 尚未 Start 的宿主也要归还监听端口。
	addr := host.Endpoint()
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.Register(func(grpc.ServiceRegistrar) error { return nil }); !errors.Is(err, errHostStopped) {
		t.Fatalf("关闭后仍可注册，err=%v", err)
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	listener.Close()
}

func TestHostRegistrationPreflight(t *testing.T) {
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer host.Stop(context.Background())
	desc := &grpc_testing.LoadBalancerStatsService_ServiceDesc
	method := desc.Methods[0]
	duplicate := &grpc.ServiceDesc{ServiceName: "repeat", HandlerType: desc.HandlerType, Methods: []grpc.MethodDesc{method, method}}
	invalid := &grpc.ServiceDesc{ServiceName: "malformed", HandlerType: desc.HandlerType, Methods: []grpc.MethodDesc{{MethodName: "bad/path", Handler: method.Handler}}}
	for _, tc := range []struct {
		name string
		desc *grpc.ServiceDesc
		impl any
		want string
	}{
		{"无描述", nil, hostQuery{}, "invalid service name"},
		{"混合流", &healthpb.Health_ServiceDesc, healthpb.UnimplementedHealthServer{}, "Unary"},
		{"重复服务", &grpc_testing.ReconnectService_ServiceDesc, hostProbe{}, "duplicate service"},
		{"重复方法", duplicate, hostQuery{}, "repeat/" + method.MethodName},
		{"非法方法", invalid, hostQuery{}, "malformed/bad/path"},
		{"实现不符", desc, hostProbe{}, desc.ServiceName},
		{"空实现", desc, (*hostQuery)(nil), desc.ServiceName},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := host.Register(func(r grpc.ServiceRegistrar) error {
				grpc_testing.RegisterReconnectServiceServer(r, hostProbe{})
				r.RegisterService(tc.desc, tc.impl)
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) || len(host.server.GetServiceInfo()) != 0 {
				t.Fatalf("非法登记未整批拒绝，err=%v", err)
			}
		})
	}
	register := func(r grpc.ServiceRegistrar) error {
		grpc_testing.RegisterLoadBalancerStatsServiceServer(r, hostQuery{})
		return nil
	}
	if err := host.Register(register); err != nil {
		t.Fatal(err)
	}
	if err := host.Register(register); err == nil || !strings.Contains(err.Error(), desc.ServiceName) {
		t.Fatalf("未识别跨批重复服务，err=%v", err)
	}
}

func TestHostServesRegisteredServicesOnOneEndpoint(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewHost returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := host.Stop(context.Background()); err != nil {
			t.Errorf("Stop returned error: %v", err)
		}
		root.Cancel()
		root.Wait()
	})
	if err := host.Register(func(registrar grpc.ServiceRegistrar) error {
		grpc_testing.RegisterLoadBalancerStatsServiceServer(registrar, hostQuery{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := host.Register(func(registrar grpc.ServiceRegistrar) error {
		grpc_testing.RegisterReconnectServiceServer(registrar, hostProbe{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := host.Start(root, nil); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	connection, err := grpc.NewClient(host.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient returned error: %v", err)
	}
	defer connection.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	reply, err := grpc_testing.NewLoadBalancerStatsServiceClient(connection).GetClientStats(ctx, &grpc_testing.LoadBalancerStatsRequest{NumRpcs: 11})
	if err != nil || reply.GetRpcsByPeer()["probe"] != 11 {
		t.Fatalf("同端点查询失败 %v %v", reply, err)
	}
	if _, err := grpc_testing.NewReconnectServiceClient(connection).Start(ctx, &grpc_testing.ReconnectParams{}); err != nil {
		t.Fatal(err)
	}
}

func TestHostRejectsRegistrationAfterStart(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewHost returned error: %v", err)
	}
	if err := host.Start(root, nil); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	t.Cleanup(func() {
		_ = host.Stop(context.Background())
		root.Cancel()
		root.Wait()
	})

	if err := host.Register(func(grpc.ServiceRegistrar) error { return nil }); err == nil {
		t.Fatal("Register after Start error = nil, want error")
	}
}

func TestHostReportsUnexpectedServeFailure(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(t.Context())
	defer func() { root.Cancel(); root.Wait() }()
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	failures := make(chan error, 1)
	if err := host.Start(root, func(err error) { failures <- err }); err != nil {
		t.Fatal(err)
	}
	// 绕过正常 Stop 关闭 listener，模拟 Serve 的终止性 Accept 错误。
	if err := host.listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failures:
		if err == nil {
			t.Fatal("未传递错误")
		}
	case <-time.After(time.Second):
		t.Fatal("未通知宿主")
	}
	_ = host.Stop(t.Context())
}

func TestHostNormalStopDoesNotReportFailure(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(t.Context())
	defer func() { root.Cancel(); root.Wait() }()
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	failures := make(chan error, 1)
	if err := host.Start(root, func(err error) { failures <- err }); err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failures:
		t.Fatalf("正常关闭误报: %v", err)
	default:
	}
}

// 业务结果已经生成但 Unary 响应尚未写出。等待超时与根取消均不能截断它。
func TestHostStopRetainsPendingReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := lifecycle.NewWaitGroupContext(t.Context())
	ready, release := make(chan struct{}), make(chan struct{})
	host, err := NewHost("127.0.0.1:0", grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		response, err := h(ctx, req)
		close(ready)
		select {
		case <-release:
			return response, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { root.Cancel(); _ = host.Stop(ctx); root.Wait() }()
	if err = host.Register(func(registrar grpc.ServiceRegistrar) error {
		grpc_testing.RegisterLoadBalancerStatsServiceServer(registrar, hostQuery{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = host.Start(root, nil); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(host.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	result := make(chan error, 1)
	go func() {
		reply, err := grpc_testing.NewLoadBalancerStatsServiceClient(conn).GetClientStats(ctx, &grpc_testing.LoadBalancerStatsRequest{NumRpcs: 11})
		if err == nil && reply.GetRpcsByPeer()["probe"] != 11 {
			err = errors.New("响应内容错误")
		}
		result <- err
	}()
	select {
	case <-ready:
	case err := <-result:
		t.Fatalf("未进入响应交付 %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	wait, leave := context.WithTimeout(ctx, 20*time.Millisecond)
	defer leave()
	if err = host.Stop(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("在途响应未释放，关闭却已返回 %v", err)
	}
	root.Cancel()
	select {
	case err := <-result:
		t.Fatalf("根取消截断响应 %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	unblock()
	if err = host.Stop(ctx); err != nil {
		t.Fatalf("续等失败 %v", err)
	}
	if err = <-result; err != nil {
		t.Fatalf("未收到原始响应 %v", err)
	}
}
