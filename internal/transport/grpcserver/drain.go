// Package grpcserver 复用 gRPC 服务端的传输收尾，不参与业务或运维协议的装配。
package grpcserver

import (
	"context"
	"errors"
	"net"
	"sync"

	"google.golang.org/grpc"
)

// Drain 由单个 gRPC 服务独占。宿主决定在业务交接还是物理关闭阶段调用。
type Drain struct {
	once sync.Once
	done chan struct{}
	err  error
}

// Wait 只发起一次 GracefulStop。期限仅约束等待者，不能强断尚在发送的响应。
func (d *Drain) Wait(ctx context.Context, server *grpc.Server, ln net.Listener) error {
	d.once.Do(func() {
		d.done = make(chan struct{})
		go func() {
			defer close(d.done)
			server.GracefulStop()
			// 启动回滚时 Serve 可能尚未接管监听器。
			if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
				d.err = err
			}
		}()
	})
	select {
	case <-d.done:
		return d.err
	default:
	}
	select {
	case <-d.done:
		return d.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
