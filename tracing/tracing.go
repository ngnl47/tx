// Package tracing 在宿主和生成分派间共享可选的 OpenTelemetry API。
// Provider 的创建、导出和关闭由进程入口负责，不改全局 OpenTelemetry 配置。
package tracing

import (
	"context"
	"sync/atomic"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// GateSampler 由宿主绑定到当前 Tracer。Start 在可信入口决定一次，返回 nil 表示未命中。
// Unsampled 仅在未命中的业务首次读取上下文时调用，须创建独立、有效且不录制的身份。
type GateSampler struct {
	Start     func(context.Context) trace.Span
	Unsampled func() trace.Span
}

type state struct {
	gate     GateSampler
	provider trace.TracerProvider
	tracer   trace.Tracer
}

var active atomic.Pointer[state]

// SetProvider 在装配前一起登记 Provider 和 Gate 策略，业务排水后传入两个 nil 解除。
// 不提供 Gate 策略时，外部入口统一交由 Provider 建根和抽样。
func SetProvider(provider trace.TracerProvider, newGate func(trace.Tracer) GateSampler) {
	if provider == nil {
		active.Store(nil)
		return
	}
	s := &state{provider: provider, tracer: provider.Tracer("github.com/ngnl47/tx")}
	if newGate != nil {
		s.gate = newGate(s.tracer)
	} else {
		s.gate.Start = func(ctx context.Context) trace.Span {
			_, span := root(s.tracer, ctx, "Gate")
			return span
		}
	}
	active.Store(s)
}

// Gate 返回进程当前的入口策略。没有 Provider 时两个操作均为空。
func Gate() GateSampler {
	if s := active.Load(); s != nil {
		return s.gate
	}
	return GateSampler{}
}

// Provider 供宿主在 HTTP 和业务 Unary 装配期复用同一采样策略。
func Provider() trace.TracerProvider {
	if s := active.Load(); s != nil {
		return s.provider
	}
	return nil
}

// Root 为无可信上游元数据的外部接入独立抽样。关闭时保留原上下文。
func Root(ctx context.Context, name string) (context.Context, trace.Span) {
	if s := active.Load(); s != nil {
		return root(s.tracer, ctx, name)
	}
	return ctx, nil
}

func root(tracer trace.Tracer, ctx context.Context, name string) (context.Context, trace.Span) {
	return tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindServer))
}

// Child 只跟随已采样的父链，不为缺少载体或未采样的消息重新抽样。
func Child(ctx context.Context, name string) (context.Context, trace.Span) {
	if s := active.Load(); s != nil && trace.SpanContextFromContext(ctx).IsSampled() {
		return s.tracer.Start(ctx, name)
	}
	return ctx, nil
}

// End 只记录失败状态，不上传业务错误文本。
func End(span trace.Span, err error) {
	end(span, err != nil)
}

// Abort 在栈展开时结束尚未交回的 Span，不捕获 panic 或记录其内容。
func Abort(span trace.Span) {
	end(span, true)
}

func end(span trace.Span, failed bool) {
	if span != nil {
		if failed {
			span.SetStatus(codes.Error, "")
		}
		span.End()
	}
}
