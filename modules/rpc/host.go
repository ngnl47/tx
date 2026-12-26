// Package rpc 提供服务实例的业务 Unary 登记与定向调用。
//
// 服务借用登记与调用能力，实例装配层负责资源的启动和关闭。
package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"

	"github.com/ngnl47/tx/internal/transport/grpcserver"
	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"google.golang.org/grpc"
)

var (
	errHostRegistrationNil = errors.New("rpc: host registration is nil")
	errHostStarted         = errors.New("rpc: host is already started")
	errHostStopped         = errors.New("rpc: host is stopped")
)

// Registrar 仅提供本实例的协议登记和监听地址。回调内同步登记生成的 Unary 服务，
// 不保留登记器。回调或校验失败时整批作废，已成功的其他批次不受影响。
type Registrar interface {
	Register(func(grpc.ServiceRegistrar) error) error
	Endpoint() string
}

var _ Registrar = (*Host)(nil)

type serviceDeclaration struct {
	desc *grpc.ServiceDesc
	impl any
}

// 先收集本批声明。grpc-go 对重复服务、实现不符和迟到登记会直接 Fatal。
type serviceBatch []serviceDeclaration

func (b *serviceBatch) RegisterService(desc *grpc.ServiceDesc, impl any) {
	*b = append(*b, serviceDeclaration{desc, impl})
}

// gRPC 按 /服务/方法 解析路由，名称不能改变分段。
func validRPCName(name string) bool {
	return name != "" && name == strings.TrimSpace(name) && !strings.Contains(name, "/")
}

// 调用方持有 registrationMu。使用 gRPC 已登记服务的快照同时检查批内重名。
func (b serviceBatch) install(server *grpc.Server) error {
	names := server.GetServiceInfo()
	for _, item := range b {
		d := item.desc
		if d == nil || !validRPCName(d.ServiceName) {
			return errors.New("rpc: invalid service name")
		}
		if len(d.Streams) != 0 || len(d.Methods) == 0 {
			return fmt.Errorf("rpc: service %q must contain only Unary methods", d.ServiceName)
		}
		if _, exists := names[d.ServiceName]; exists {
			return fmt.Errorf("rpc: duplicate service %q", d.ServiceName)
		}
		names[d.ServiceName] = grpc.ServiceInfo{}
		handler := reflect.TypeOf(d.HandlerType)
		impl := reflect.ValueOf(item.impl)
		if handler == nil || handler.Kind() != reflect.Pointer || handler.Elem().Kind() != reflect.Interface ||
			!impl.IsValid() || (impl.Kind() == reflect.Pointer && impl.IsNil()) || !impl.Type().Implements(handler.Elem()) {
			return fmt.Errorf("rpc: invalid implementation %T for service %q", item.impl, d.ServiceName)
		}
		methods := make(map[string]bool, len(d.Methods))
		for _, m := range d.Methods {
			if !validRPCName(m.MethodName) || m.Handler == nil || methods[m.MethodName] {
				return fmt.Errorf("rpc: invalid or duplicate method %s/%s", d.ServiceName, m.MethodName)
			}
			methods[m.MethodName] = true
		}
	}
	for _, item := range b {
		server.RegisterService(item.desc, item.impl)
	}
	return nil
}

// Host 独占本实例的业务监听，Start 后不再接受协议登记。
type Host struct {
	listener net.Listener
	server   *grpc.Server

	// registrationMu 串行化协议登记与启停；状态读写另由 mu 保护。
	registrationMu sync.Mutex

	mu        sync.Mutex
	started   bool
	stopped   bool
	serveDone chan struct{}
	serveErr  error
	drain     grpcserver.Drain
}

// NewHost 在登记协议前绑定监听地址。即使未启动，调用方也要调用 Stop 回收监听。
func NewHost(address string, options ...grpc.ServerOption) (*Host, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return nil, fmt.Errorf("rpc: host listen address is empty")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("rpc: host listen %s: %w", address, err)
	}
	return &Host{
		listener: listener,
		server:   grpc.NewServer(options...),
	}, nil
}

// Register 在 Host 启动前登记一批 Unary 服务，与其他登记和启停互斥。
func (host *Host) Register(register func(grpc.ServiceRegistrar) error) error {
	if host == nil || register == nil {
		return errHostRegistrationNil
	}
	host.registrationMu.Lock()
	defer host.registrationMu.Unlock()

	host.mu.Lock()
	if host.stopped {
		host.mu.Unlock()
		return errHostStopped
	}
	if host.started {
		host.mu.Unlock()
		return errHostStarted
	}
	server := host.server
	host.mu.Unlock()
	var batch serviceBatch
	if err := register(&batch); err != nil {
		return err
	}
	return batch.install(server)
}

// Start 启动全部已注册协议，并将服务任务登记到 root。
// 非预期退出同步通知 onFailure；回调只报告错误，不应在回调内等待本 Host 关闭。
func (host *Host) Start(root *lifecycle.WaitGroupContext, onFailure func(error)) error {
	if host == nil {
		return fmt.Errorf("rpc: host is nil")
	}
	if root == nil {
		return fmt.Errorf("rpc: host lifecycle is not configured")
	}
	host.registrationMu.Lock()
	defer host.registrationMu.Unlock()

	host.mu.Lock()
	if host.stopped {
		host.mu.Unlock()
		return errHostStopped
	}
	if host.started {
		host.mu.Unlock()
		return errHostStarted
	}
	host.started = true
	host.serveDone = make(chan struct{})
	server, listener, done := host.server, host.listener, host.serveDone
	host.mu.Unlock()

	if err := root.Go(func(ctx context.Context) {
		// 回滚时根取消也要唤醒 Serve，复用正常排水，不能强断已接纳调用。
		stop := context.AfterFunc(ctx, func() { _ = host.Stop(context.Background()) })
		defer stop()
		err := server.Serve(listener)
		host.mu.Lock()
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) && ctx.Err() == nil && !host.stopped {
			host.serveErr = fmt.Errorf("rpc: host serve: %w", err)
			txlog.ErrorContext(ctx, "业务 RPC 监听异常退出", "endpoint", listener.Addr().String(), "err", err)
		}
		failure := host.serveErr
		close(done)
		host.mu.Unlock()
		if failure != nil && onFailure != nil {
			onFailure(failure)
		}
	}); err != nil {
		host.mu.Lock()
		host.started = false
		host.serveDone = nil
		host.mu.Unlock()
		return err
	}
	return nil
}

// Stop 停止接入并等待在途响应交付，超时可续等。协议专属状态仍由服务负责。
func (host *Host) Stop(ctx context.Context) error {
	if host == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	host.registrationMu.Lock()
	host.mu.Lock()
	host.stopped = true
	serveDone := host.serveDone
	host.mu.Unlock()
	host.registrationMu.Unlock()

	if err := host.drain.Wait(ctx, host.server, host.listener); err != nil || serveDone == nil {
		return err
	}
	select {
	case <-serveDone:
		return host.serveErr
	default:
	}
	select {
	case <-serveDone:
		return host.serveErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Endpoint 返回实际绑定地址；NewHost 使用零端口时，返回值包含系统选择的端口。
func (host *Host) Endpoint() string {
	if host == nil {
		return ""
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.listener == nil {
		return ""
	}
	return host.listener.Addr().String()
}
