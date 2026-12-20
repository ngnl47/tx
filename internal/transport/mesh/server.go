// Package mesh 承载内部 gRPC Unary，复用原生服务描述和拦截器。
// 来源为 Due transport/grpc，许可见 tx/third_party/due/LICENSE。
package mesh

import (
	"context"
	"errors"
	"net"
	"runtime/debug"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	ln       net.Listener
	endpoint string
	server   *grpc.Server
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

// Close 等待已接纳的调用完成。尚未进入 Serve 时，监听器仍由创建者负责。
func (s *Server) Close() error {
	s.server.GracefulStop()
	if err := s.ln.Close(); !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if value := recover(); value != nil {
			log.ErrorContext(ctx, "Mesh 调用异常", "method", info.FullMethod, "panic", value, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}
