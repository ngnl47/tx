// Package mesh 承载内部 gRPC Unary，复用原生服务描述和拦截器。
// 来源为 Due transport/grpc，许可见 tx/third_party/due/LICENSE。
package mesh

import (
	"context"
	"net"
	"runtime/debug"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/grpcserver"
	"github.com/ngnl47/tx/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	ln       net.Listener
	endpoint string
	server   *grpc.Server
	drain    grpcserver.Drain
}

// Listen 在登记前保留实际端口。宿主完成服务注册后运行 Serve，负责观察返回错误。
func Listen(address string, opts ...grpc.ServerOption) (*Server, error) {
	ln, ep, err := transport.ListenEndpoint("grpc", address, false)
	if err != nil {
		return nil, err
	}
	// 保留外层 UnaryInterceptor 的结果统计，恢复发生在业务执行侧。
	options := append([]grpc.ServerOption{grpc.ChainUnaryInterceptor(recoverUnary)}, opts...)
	return &Server{ln: ln, endpoint: ep, server: grpc.NewServer(options...)}, nil
}

func (s *Server) Endpoint() string { return s.endpoint }
func (s *Server) Addr() string     { return s.ln.Addr().String() }
func (s *Server) RegisterService(desc *grpc.ServiceDesc, provider any) {
	s.server.RegisterService(desc, provider)
}
func (s *Server) Serve() error { return s.server.Serve(s.ln) }

// Drain 停止接入，等到 gRPC 完成在途调用的响应收尾。等待超时后可继续等待。
func (s *Server) Drain(ctx context.Context) error { return s.drain.Wait(ctx, s.server, s.ln) }

func (s *Server) Close() error { return s.Drain(context.Background()) }

func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if value := recover(); value != nil {
			log.ErrorContext(ctx, "Mesh 调用异常", "method", info.FullMethod, "panic", value, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}
