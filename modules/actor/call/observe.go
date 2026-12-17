package call

import (
	"context"
	"sync"
	"time"

	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ForwardGate 只在可信 Node 路由抽样。Next 成功即交出上下文，不能在这里结束 Span。
func ForwardGate(c node.Context, method *metrics.ActorMethod, fail func(node.Context, error) error) {
	if err := Enter(c, Client); err != nil {
		method.On(metrics.Gate).Failed(metrics.Source)
		_ = fail(c, err)
		return
	}
	if err := c.Next(); err != nil {
		method.On(metrics.Gate).Failed(metrics.Delivery)
		HandleGate(c, method, func(node.Context) ([]byte, error) { return nil, err }, fail)
	}
}

// handlerContext 只覆盖本次业务调用的标准上下文。原生身份、消息和回复出口仍由 Due 持有。
type handlerContext struct {
	dueContext
	ctx context.Context
}

func (c *handlerContext) Context() context.Context { return c.ctx }

func (c *handlerContext) SetValue(key, value any) {
	c.dueContext.SetValue(key, value)
	c.ctx = trace.ContextWithSpan(c.dueContext.Context(), trace.SpanFromContext(c.ctx))
}

// lazyGate 只用于 Gate 未命中。首次读取和写值串行，已返回的上下文仍是当时的快照。
type lazyGate struct {
	handlerContext
	mu        sync.Mutex
	unsampled func() trace.Span
}

func (c *lazyGate) Context() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx == nil {
		c.ctx = trace.ContextWithSpan(c.dueContext.Context(), c.unsampled())
	}
	return c.ctx
}

func (c *lazyGate) SetValue(key, value any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx == nil {
		c.dueContext.SetValue(key, value)
		return
	}
	c.handlerContext.SetValue(key, value)
}

// StartHandler 在来源和解码通过后调用。Gate 也必须传递未采样决定，防止下游 Mesh 再次抽样。
func StartHandler(c node.Context, method *metrics.ActorMethod) (node.Context, trace.Span) {
	if tracing.Provider() == nil {
		return c, nil
	}
	ctx := c.Context()
	entry, _ := ctx.Value(sourceKey{}).(*gateEntry)
	if entry != nil {
		if entry.span == nil {
			return &lazyGate{handlerContext: handlerContext{dueContext: c}, unsampled: tracing.Gate().Unsampled}, nil
		}
		ctx = trace.ContextWithSpan(ctx, entry.span)
	}
	ctx, span := tracing.Child(ctx, method.Method)
	if entry == nil && span == nil {
		return c, nil
	}
	return &handlerContext{dueContext: c, ctx: ctx}, span
}

// Begin 在生成分派的共用入口结束投递等待。只有 Handle 匹配过且未取消的请求才带有 pending。
// 权限由 RequireSource 独立核验，观测通道不参与授权。
func Begin(c node.Context, method *metrics.ActorMethod) *metrics.ActorRoute {
	if op, ok := c.(operationContext); ok {
		if op.wait.mark.IsZero() {
			return nil
		}
		elapsed := time.Since(op.wait.mark)
		channel := metrics.Mesh
		if SourceOf(c.Context()) == Client {
			channel = op.direct
		}
		r := method.On(channel)
		r.Waited(elapsed)
		if op.wait.sampled {
			trace.SpanFromContext(op.wait.ctx).SetAttributes(attribute.Int64("tx.actor.wait_ns", elapsed.Nanoseconds()))
		}
		if channel == metrics.Mesh {
			op.wait.mesh = r
			op.wait.handoff = op.wait.sampled
		}
		return r
	}
	source := c.Context().Value(sourceKey{})
	if stamp, ok := source.(*gateEntry); ok {
		if stamp.queued.IsZero() {
			return nil
		}
		elapsed := time.Since(stamp.queued)
		r := method.On(metrics.Gate)
		r.Waited(elapsed)
		if stamp.span != nil && stamp.span.IsRecording() {
			stamp.span.SetAttributes(attribute.Int64("tx.actor.wait_ns", elapsed.Nanoseconds()))
		}
		return r
	}
	if source == Local {
		return method.On(metrics.Local)
	}
	return method.On(metrics.Tell)
}

// Submit 只测外部响应的原路提交。抽样入口和通道直方图共用一次计时，不包含客户端确认。
func Submit(r *metrics.ActorRoute, span trace.Span, send func() error) error {
	record := span != nil && span.IsRecording()
	if r == nil && !record {
		return send()
	}
	start := time.Now()
	err := send()
	elapsed := time.Since(start)
	r.Submitted(elapsed, err)
	if record {
		span.SetAttributes(attribute.Int64("tx.actor.submit_ns", elapsed.Nanoseconds()))
	}
	return err
}

// HandleGate 持有入口根段直到分派和响应提交结束。仅录制根段时也要独立收尾。
// fail 返回错误响应本身的提交结果。分派未返回时不补发响应，原 panic 继续交给 Due。
func HandleGate(c node.Context, method *metrics.ActorMethod, run func(node.Context) ([]byte, error), fail func(node.Context, error) error) {
	stamp, _ := c.Context().Value(sourceKey{}).(*gateEntry)
	var span trace.Span
	var err error
	var completed bool
	if stamp != nil && stamp.span != nil && stamp.span.IsRecording() {
		span = stamp.span
		// 保持命名在等待和提交计时之外。分派、编码或提交中断时没有正常结果。
		defer func() {
			span.SetName("Gate " + method.Command)
			if completed {
				tracing.End(span, err)
			} else {
				tracing.Abort(span)
			}
		}()
	}
	body, err := run(c)
	var r *metrics.ActorRoute
	if stamp != nil {
		r = method.On(metrics.Gate)
		r.Protocol(stamp.received)
	}
	submitSpan := span
	if err == nil && body != nil {
		err = Submit(r, span, func() error { return c.Response(body) })
		// 两次提交分别计数，Trace 保留首次响应的耗时。
		submitSpan = nil
	}
	if err != nil {
		// 原错误决定入口结果，错误响应自身失败也不再补发。
		_ = Submit(r, submitSpan, func() error { return fail(c, err) })
	}
	completed = true
}
