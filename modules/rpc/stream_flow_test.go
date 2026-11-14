package rpc

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	rpcpb "github.com/ngnl47/tx/modules/rpc/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// 服务端不读流，使用真实 gRPC 流控复现发送阻塞，不依赖网络或远端逐项响应。
type unreadStreamServer struct {
	rpcpb.UnimplementedDeliveryServiceServer
}

func (*unreadStreamServer) CallStream(stream rpcpb.DeliveryService_CallStreamServer) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

type discardStreamServer struct {
	rpcpb.UnimplementedDeliveryServiceServer
}

func (*discardStreamServer) CallStream(stream rpcpb.DeliveryService_CallStreamServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
}

func newBufferedStreamConnection(t testing.TB, server rpcpb.DeliveryServiceServer, options ...grpc.ServerOption) *grpcConnection {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	host := grpc.NewServer(options...)
	rpcpb.RegisterDeliveryServiceServer(host, server)
	done := make(chan struct{})
	go func() { defer close(done); _ = host.Serve(listener) }()
	connection, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	client := &grpcConnection{connection: connection, client: rpcpb.NewDeliveryServiceClient(connection)}
	t.Cleanup(func() { _ = client.Close(); host.Stop(); _ = listener.Close(); <-done })
	return client
}

func TestTellStreamReportsFullUnderGRPCFlowControl(t *testing.T) {
	connection := newBufferedStreamConnection(t, &unreadStreamServer{}, grpc.StaticStreamWindowSize(65535), grpc.StaticConnWindowSize(65535))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	delivery := Delivery{Route: InstanceRoute("game"), MessageType: "large", Payload: make([]byte, 1<<20)}
	for {
		err := connection.TellStream(ctx, delivery)
		if errors.Is(err, ErrTellQueueFull) {
			break
		}
		if err != nil {
			t.Fatalf("服务端不读流时的提交结果：%v", err)
		}
	}
	s, err := connection.getCallStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := s.ctx.Err(); err != nil {
		t.Fatalf("提交方取消关闭了共享流：%v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- connection.Close() }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("写出受流控阻塞时 Close 返回 %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("显式关闭未在排水期限后中断 gRPC 流控")
	}
	select {
	case <-s.writerDone:
	default:
		t.Fatal("连接已关闭，writer 仍在运行")
	}
}

func TestCallStreamDeadlineInterruptsGRPCFlowControl(t *testing.T) {
	c := newBufferedStreamConnection(t, &unreadStreamServer{}, grpc.StaticStreamWindowSize(65535), grpc.StaticConnWindowSize(65535))
	s, err := c.getCallStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 1<<20)
	if err := tell(t.Context(), c, "large", payload); err != nil {
		t.Fatal(err)
	}
	waitOutstanding(t, s, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = c.CallStream(ctx, Delivery{Route: InstanceRoute("game"), MessageType: "call", Payload: payload})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("流控发送未按操作期限结束：%v", err)
	}
	select {
	case <-s.ctx.Done():
	default:
		t.Fatal("底层 Send 仍受流控阻塞")
	}
	if err := tell(t.Context(), c, "next", nil); err != nil {
		t.Fatalf("后续新请求无法重新开流：%v", err)
	}
}

func BenchmarkTellStreamGRPC(b *testing.B) {
	connection := newBufferedStreamConnection(b, &discardStreamServer{})
	benchmarkTellAdmission(b, connection)
}
