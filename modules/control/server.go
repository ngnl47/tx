package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/transport/grpcserver"
	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"google.golang.org/grpc"
)

// ServerOptions 声明同一控制端口暴露的运维接口。
// Lifecycle 必须提供。
type ServerOptions struct {
	Lifecycle LifecycleController
	// OnFailure 报告非预期退出；回调不能等待当前任务结束。
	OnFailure func(error)
}

// Server 在独立端口暴露进程控制面。它不承载业务协议，也不注册到服务发现。
type Server struct {
	listener net.Listener
	grpc     *grpc.Server

	stopOnce sync.Once
	drain    grpcserver.Drain

	stopped atomic.Bool
}

// StartServer 启动控制面 gRPC 服务。endpoint 为空表示禁用控制面。
// 服务任务登记到 tasks，进程生命周期取消时会同步关闭监听端口。
func StartServer(tasks lifecycle.Tasks, endpoint string, options ServerOptions) (*Server, error) {
	if strings.TrimSpace(endpoint) == "" {
		return nil, nil
	}
	if tasks == nil {
		return nil, lifecycle.ErrStopping
	}
	if options.Lifecycle == nil {
		return nil, ErrControllerNil
	}

	listener, err := net.Listen("tcp", endpoint)
	if err != nil {
		return nil, fmt.Errorf("control: listen %s: %w", endpoint, err)
	}
	grpcServer := grpc.NewServer()
	if err := RegisterLifecycleService(grpcServer, options.Lifecycle); err != nil {
		_ = listener.Close()
		return nil, err
	}

	server := &Server{listener: listener, grpc: grpcServer}
	if err := tasks.Go(func(ctx context.Context) {
		stop := context.AfterFunc(ctx, server.Stop)
		defer stop()
		if serveErr := grpcServer.Serve(listener); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) && ctx.Err() == nil && !server.stopped.Load() {
			txlog.Error("control gRPC service stopped unexpectedly", "err", serveErr)
			if options.OnFailure != nil {
				options.OnFailure(fmt.Errorf("control: serve: %w", serveErr))
			}
		}
	}); err != nil {
		server.Stop()
		return nil, err
	}
	return server, nil
}

// Endpoint 返回控制面实际监听地址；Server 为空时返回空字符串。
func (server *Server) Endpoint() string {
	if server == nil || server.listener == nil {
		return ""
	}
	return server.listener.Addr().String()
}

// Shutdown 停止接入并等待已受理的控制请求返回。超时仅结束本次等待，可继续收尾。
func (server *Server) Shutdown(ctx context.Context) error {
	if server == nil {
		return nil
	}
	server.stopped.Store(true)
	return server.drain.Wait(ctx, server.grpc, server.listener)
}

// Stop 立即停止控制端口。该方法可以并发、重复调用。
func (server *Server) Stop() {
	if server == nil {
		return
	}
	server.stopOnce.Do(func() {
		server.stopped.Store(true)
		if server.grpc != nil {
			server.grpc.Stop()
		}
		if server.listener != nil {
			_ = server.listener.Close()
		}
	})
}
