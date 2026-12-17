// Package call 将内部 RPC 的一次结果等待关联到 Due 原生 Actor 消息。
// 它不持有邮箱、Actor、归属或网络连接；取消不重投已发送请求。
package call

import (
	"context"
	"sync"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Calls 由一个 Node 的内部服务持有，零值可用。
// Seq 仅用于该 Node 内 Actor.Deliver 的结果关联，不是客户端请求或 SID 序号。
type Calls struct {
	// DirectChannel 仅标识直连接入的观测通道，零值为通用直连。由宿主在启动时设置。
	DirectChannel metrics.ActorChannel
	mu            sync.Mutex
	next          int32
	pending       map[int32]*pending
}

type pending struct {
	ctx     context.Context
	done    chan result
	started bool
	sampled bool
	handoff bool
	mark    time.Time
	mesh    *metrics.ActorRoute
}

type result struct {
	body []byte
	err  error
}

// Do 登记等待后只投递一次；send 必须进入原生 Actor 消息队列。
// 返回取消只表示调用方不再等待，不证明已经开始的 Handler 退出。
func (calls *Calls) Do(ctx context.Context, route int32, body []byte, send func(*cluster.Message) error) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wait := &pending{ctx: ctx, done: make(chan result, 1)}
	if tracing.Provider() != nil {
		wait.sampled = trace.SpanFromContext(ctx).IsRecording()
	}
	calls.mu.Lock()
	if calls.pending == nil {
		calls.pending = make(map[int32]*pending)
	}
	for {
		calls.next++
		if calls.next != 0 && calls.pending[calls.next] == nil {
			break
		}
	}
	seq := calls.next
	wait.mark = metrics.ActorStart(wait.sampled)
	calls.pending[seq] = wait
	calls.mu.Unlock()
	defer func() {
		calls.mu.Lock()
		delete(calls.pending, seq)
		calls.mu.Unlock()
	}()
	if err := send(&cluster.Message{Route: route, Seq: seq, Data: body}); err != nil {
		return nil, err
	}
	select {
	case out := <-wait.done:
		if wait.handoff {
			elapsed := time.Since(wait.mark)
			trace.SpanFromContext(ctx).SetAttributes(attribute.Int64("tx.actor.handoff_ns", elapsed.Nanoseconds()))
		}
		return out.body, out.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Handle 只在相应内部 Call 的 Actor Handler 中调用；失效请求不再执行。
// 原 RPC 上下文覆盖本地 Deliver 的默认上下文，保留取消与操作范围。
func (calls *Calls) Handle(c node.Context, run func(node.Context) ([]byte, error)) {
	calls.mu.Lock()
	wait := calls.pending[c.Seq()]
	if wait != nil {
		if wait.started {
			calls.mu.Unlock()
			return
		}
		wait.started = true
	}
	calls.mu.Unlock()
	if wait == nil {
		return
	}
	if err := wait.ctx.Err(); err != nil {
		wait.done <- result{err: err}
		return
	}
	body, err := run(operationContext{dueContext: c, wait: wait, direct: calls.DirectChannel})
	// 已取消的等待仍按原语义送入有缓冲的结果通道，不计作存活调用的响应提交。
	submit := wait.mesh
	if (submit != nil || wait.handoff) && wait.ctx.Err() != nil {
		submit = nil
		wait.handoff = false
	}
	if wait.handoff {
		// 等待已计完。复用时间点，借助 done 同步给接收端，在 RPC 返回前记录含唤醒的交接耗时。
		wait.mark = time.Now()
	}
	wait.done <- result{body: body, err: err}
	submit.Submitted(0, nil)
}

type dueContext = node.Context

type operationContext struct {
	dueContext
	wait   *pending
	direct metrics.ActorChannel
}

func (c operationContext) Context() context.Context { return c.wait.ctx }
