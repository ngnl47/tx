package rpc

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
)

func TestHostRegistrationDoesNotExposeServerLifecycle(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	host := &Host{server: server}
	if err := host.Register(func(registrar grpc.ServiceRegistrar) error {
		if _, ok := registrar.(interface{ Stop() }); ok {
			t.Fatal("协议注册入口暴露共享服务器 Stop")
		}
		if _, ok := registrar.(interface{ GracefulStop() }); ok {
			t.Fatal("协议注册入口暴露共享服务器 GracefulStop")
		}
		healthpb.RegisterHealthServer(registrar, health.NewServer())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := server.GetServiceInfo()["grpc.health.v1.Health"]; !ok {
		t.Fatal("受限注册入口未注册协议")
	}
}

func TestHostServesRegisteredServicesOnOneEndpoint(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	host, err := NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewHost returned error: %v", err)
	}
	if err := host.Register(func(registrar grpc.ServiceRegistrar) error {
		healthpb.RegisterHealthServer(registrar, health.NewServer())
		return nil
	}); err != nil {
		t.Fatalf("register health service: %v", err)
	}
	if err := host.Register(func(registrar grpc.ServiceRegistrar) error {
		reflectionpb.RegisterServerReflectionServer(registrar, reflection.NewServer(reflection.ServerOptions{Services: host.server}))
		return nil
	}); err != nil {
		t.Fatalf("register delivery service: %v", err)
	}
	if err := host.Start(root, nil); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := host.Stop(context.Background()); err != nil {
			t.Errorf("Stop returned error: %v", err)
		}
		root.Cancel()
		root.Wait()
	})

	connection, err := grpc.NewClient(host.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient returned error: %v", err)
	}
	defer connection.Close()
	if _, err := healthpb.NewHealthClient(connection).Check(context.Background(), &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("health Check returned error: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	stream, err := reflectionpb.NewServerReflectionClient(connection).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&reflectionpb.ServerReflectionRequest{MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: ""}}); err != nil {
		t.Fatal(err)
	}
	response, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetListServicesResponse().GetService()) != 2 {
		t.Fatalf("同端点协议列表: %v", response)
	}
	_ = stream.CloseSend()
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
		healthpb.RegisterHealthServer(registrar, health.NewServer())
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
		reply, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		if err == nil && reply.GetStatus() != healthpb.HealthCheckResponse_SERVING {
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
