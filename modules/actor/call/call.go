// Package call 将 Due 单次执行结果交给 Mesh 或直连入口。取消只结束等待，不重投。
package call

import (
	"context"
	"time"

	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Request 由可信接收端在解包和准入后构造。实体目标由本代句柄决定。
type Request struct {
	// UID 是传输携带的身份，可与目标实体 ID 不同。
	UID int64
	// Route 是 Kind 内已登记的本地方法编号。
	Route int32
	// Input 是交给 Handler 的独占载荷。接纳后调用方不得再访问其可变内容。
	Input any
	// Method 指向生成的静态方法描述，nil 表示不采集该方法的指标。
	Method *metrics.ActorMethod
	// DirectChannel 仅取 metrics.Direct（零值）或 metrics.KCP，用于直连观测，不授予来源权限。
	DirectChannel metrics.ActorChannel
	// NotStarted 可选，仅提交拒绝或确认跳过时调用一次。允许晚于调用方返回，
	// 必须独立于请求存活、立即返回且不等待 Actor 退出。
	NotStarted func()
}

// callEntry 仅在需要等待时间时随上下文传递，不保存调用结果或池化请求。
type callEntry struct {
	source Source
	queued time.Time
	route  *metrics.ActorRoute
	span   trace.Span
}

// Do 向本代提交一次并等待执行结果。可信入口用 WithSource 建立来源，Handler 仍核验方法权限。
// 业务错误随正常返回交付。panic 的提交结果未知，不能按未执行处理。
//
//	拒绝 → 调用方结算未开工
//	接纳 → 消费者完成一次 → 交给仍在等待的调用方或留在单次缓冲中
func Do(ctx context.Context, a *node.Actor, req Request) ([]byte, error) {
	source := SourceOf(ctx)
	channel := metrics.Mesh
	if source == Client {
		channel = req.DirectChannel
	}
	obs := req.Method.On(channel)
	var span trace.Span
	if tracing.Provider() != nil {
		if parent := trace.SpanFromContext(ctx); parent.IsRecording() {
			span = parent
		}
	}
	if start := metrics.ActorStart(span != nil); !start.IsZero() {
		ctx = context.WithValue(ctx, sourceKey{}, &callEntry{source: source, queued: start, route: obs, span: span})
	}

	done := make(chan node.ActorResult, 1)
	mesh := channel == metrics.Mesh
	// 仅采样的 Mesh 需要跨协程交接时间，通道发送先于等待方读取。
	var handoff *time.Time
	if mesh && span != nil {
		handoff = new(time.Time)
	}
	skipped := req.NotStarted
	err := a.Submit(ctx, req.UID, req.Route, req.Input, func(out node.ActorResult) {
		if out.State == node.ActorSkipped {
			obs.Failed(metrics.Delivery)
			if skipped != nil {
				defer func() { done <- out }()
				skipped()
				return
			}
		}
		if handoff != nil && out.State == node.ActorReturned {
			*handoff = time.Now()
		}
		done <- out
	})
	if err != nil {
		obs.Failed(metrics.Delivery)
		if skipped != nil {
			skipped()
		}
		return nil, err
	}
	select {
	case out := <-done:
		if mesh && out.State == node.ActorReturned && (obs != nil || handoff != nil) && ctx.Err() == nil {
			obs.Submitted(0, nil)
			if handoff != nil {
				span.SetAttributes(attribute.Int64("tx.actor.handoff_ns", time.Since(*handoff).Nanoseconds()))
			}
		}
		return out.Body, out.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
