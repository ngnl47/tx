package mesh

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	txlog "github.com/ngnl47/tx/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// 模拟生成服务使用的 unary 描述和不透明字节载荷。
type echo interface {
	invoke(context.Context, *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error)
}

var echoDesc = grpc.ServiceDesc{ServiceName: "game.Role", HandlerType: (*echo)(nil),
	Methods: []grpc.MethodDesc{{MethodName: "Ping", Handler: func(s any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		in := new(wrapperspb.BytesValue)
		if err := dec(in); err != nil {
			return nil, err
		}
		return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: s, FullMethod: "/game.Role/Ping"}, func(ctx context.Context, r any) (any, error) {
			return s.(echo).invoke(ctx, r.(*wrapperspb.BytesValue))
		})
	}}}}

type probe struct {
	entered chan struct{}
	release chan struct{}
}

func (p *probe) invoke(ctx context.Context, in *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error) {
	switch string(in.Value) {
	case "reject":
		return nil, status.Error(codes.FailedPrecondition, "拒绝")
	case "panic":
		panic("仅服务端保留")
	case "cancel":
		close(p.entered)
		<-ctx.Done()
		return nil, ctx.Err()
	case "hold":
		close(p.entered)
		<-p.release
	case "trace":
		if metadata.ValueFromIncomingContext(ctx, "traceparent") == nil {
			return nil, status.Error(codes.InvalidArgument, "缺失调用上下文")
		}
	}
	return in, nil
}

func TestReservedBeforeServe(t *testing.T) {
	s, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if l, err := net.Listen("tcp", s.Addr()); err == nil {
		l.Close()
		t.Fatal("端口未保留")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	if err = s.Serve(); !errors.Is(err, grpc.ErrServerStopped) {
		t.Fatal(err)
	}
}

func TestMeshUnaryAndGracefulStop(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	releaseIdentity := txlog.BindResource(slog.String("instance_id", "game-1"))
	defer releaseIdentity()
	for _, op := range []string{"hold", "cancel"} {
		t.Run(op, func(t *testing.T) {
			output.Reset()
			p := &probe{entered: make(chan struct{}), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(p.release) })
			observed := make(chan codes.Code, 8)
			s, err := Listen("127.0.0.1:0", grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
				resp, err := h(ctx, req)
				observed <- status.Code(err)
				return resp, err
			}))
			if err != nil {
				t.Fatal(err)
			}
			s.RegisterService(&echoDesc, p)
			serve := make(chan error, 1)
			go func() { serve <- s.Serve() }()
			defer s.Close()
			defer release()
			c, err := NewClient("n1", s.Addr(), grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if method != "/game.Role/Ping" {
					t.Errorf("路径 %q", method)
				}
				return invoker(metadata.AppendToOutgoingContext(ctx, "traceparent", "test"), method, req, reply, cc, opts...)
			}))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			call := func(data string) error {
				var reply wrapperspb.BytesValue
				err := c.Call(ctx, "game.Role", "Ping", wrapperspb.Bytes([]byte(data)), &reply)
				if err == nil && string(reply.Value) != data {
					t.Error("原始字节改变")
				}
				return err
			}
			for _, tc := range []struct {
				input string
				code  codes.Code
			}{{"reject", codes.FailedPrecondition}, {"panic", codes.Internal}, {"trace", codes.OK}, {"\x00\xff", codes.OK}} {
				err := call(tc.input)
				if tc.input == "panic" && err != nil && strings.Contains(err.Error(), "仅服务端保留") {
					t.Fatal("原始异常暴露给调用方")
				}
				if status.Code(err) != tc.code || <-observed != tc.code {
					t.Fatal(tc.input, err)
				}
			}
			// 恢复器只向调用方交付通用错误，服务端保留原异常、方法、身份和堆栈。
			for _, key := range []string{"/game.Role/Ping", "仅服务端保留", "game-1", "recoverUnary", "stack"} {
				if !strings.Contains(output.String(), key) {
					t.Fatalf("异常日志缺少 %q: %s", key, output.String())
				}
			}
			result := make(chan error, 1)
			go func() { result <- call(op) }()
			select {
			case <-p.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			wait, leave := context.WithTimeout(ctx, 20*time.Millisecond)
			defer leave()
			if err := s.Drain(wait); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("调用仍在执行，排水却已返回 %v", err)
			}
			stopped := make(chan error, 1)
			go func() { stopped <- s.Close() }()
			// 监听器已关闭后，已执行的调用仍由 GracefulStop 等待。
			for {
				conn, err := net.DialTimeout("tcp", s.Addr(), 100*time.Millisecond)
				if err != nil {
					break
				}
				conn.Close()
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
				time.Sleep(time.Millisecond)
			}
			select {
			case <-stopped:
				t.Fatal("提前结束")
			default:
			}
			if op == "hold" {
				release()
				if err := <-result; err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
				if status.Code(<-result) != codes.Canceled {
					t.Fatal("取消未传播")
				}
			}
			if err := <-stopped; err != nil {
				t.Fatal(err)
			}
			if err := <-serve; err != nil {
				t.Fatal(err)
			}
		})
	}
}
