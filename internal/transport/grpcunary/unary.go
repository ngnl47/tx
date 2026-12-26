// Package grpcunary 提供业务 Unary 的观测选项和异常恢复。
package grpcunary

import (
	"context"
	"runtime/debug"

	"github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Options 在实例装配时读取当前追踪提供者。enabled 只控制 Prometheus 指标。
func Options(enabled bool) (dial []grpc.DialOption, serve []grpc.ServerOption) {
	if enabled {
		client, server := metrics.UnaryInterceptors()
		// 统计在恢复链之外，确保业务 panic 按 Internal 计数。
		dial = append(dial, grpc.WithChainUnaryInterceptor(client))
		serve = append(serve, grpc.UnaryInterceptor(server))
	}
	if provider := tracing.Provider(); provider != nil {
		options := []otelgrpc.Option{
			otelgrpc.WithTracerProvider(provider),
			otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
			otelgrpc.WithPropagators(propagation.TraceContext{}),
		}
		dial = append(dial, grpc.WithStatsHandler(otelgrpc.NewClientHandler(options...)))
		serve = append(serve, grpc.StatsHandler(otelgrpc.NewServerHandler(options...)))
	}
	return dial, serve
}

// Recover 只在服务端记录异常及调用栈，调用方收到统一的 Internal 错误。
func Recover(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if value := recover(); value != nil {
			log.ErrorContext(ctx, "业务 Unary 调用异常", "method", info.FullMethod, "panic", value, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}
