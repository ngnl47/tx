package call

import (
	"context"
	"fmt"
	"time"

	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/otel/trace"
)

// Source 是本次调用的可信入口类别，与传输协议和响应出口无关。
// 允许集合可按位组合；一次调用的来源只能是其中一个值。
type Source uint8

const (
	Client Source = 1 << iota
	Cluster
	Local
)

type sourceKey struct{}

// 大厅投递沿用来源键，一次 SetValue 携带跨邮箱的时间点和采样决定。
type gateEntry struct {
	received, queued time.Time
	span             trace.Span
}

// WithSource 供可信接入建立本次调用来源，保留取消、期限和业务上下文。
// 不接受客户端正文作为来源；跨进程调用由接收入口重新建立来源。
func WithSource(ctx context.Context, source Source) context.Context {
	return context.WithValue(ctx, sourceKey{}, source)
}

// SourceOf 返回服务端建立的来源；未建立时为零，不默认授予权限。
func SourceOf(ctx context.Context) Source {
	switch v := ctx.Value(sourceKey{}).(type) {
	case *gateEntry:
		return Client
	case *callEntry:
		return v.source
	case Source:
		return v
	default:
		return 0
	}
}

// RequireSource 在业务 Handler 前检查生成声明允许的来源。
func RequireSource(ctx context.Context, allowed Source) error {
	source := SourceOf(ctx)
	if (source != Client && source != Cluster && source != Local) || source&allowed == 0 {
		return fmt.Errorf("actor: invocation source %d is not allowed by %d", source, allowed)
	}
	return nil
}

// Enter 在原生路由的可信接收入口核验传输身份，再建立来源。
// Gate/集群 Tell 在 Next 前调用；本地 Tell 在仅本地开放的生成入口调用。
// SetValue 使用原生 Context，使 Next 保留来源及原生响应目标。
func Enter(c node.Context, source Source) error {
	valid := false
	var received time.Time
	switch source {
	case Client:
		received = metrics.ActorStart(false)
		valid = c.GID() != ""
	case Cluster:
		valid = c.GID() == "" && c.NID() != ""
	case Local:
		valid = c.GID() == "" && c.NID() != "" && c.NID() == c.Proxy().GetID()
	}
	if !valid {
		return fmt.Errorf("actor: invalid transport identity for source %d", source)
	}
	if source == Client {
		start := tracing.Gate().Start
		if start != nil || !received.IsZero() {
			var span trace.Span
			if start != nil {
				span = start(c.Context())
			}
			c.SetValue(sourceKey{}, &gateEntry{received: received, queued: metrics.ActorStart(span != nil && span.IsRecording()), span: span})
			return nil
		}
	}
	c.SetValue(sourceKey{}, source)
	return nil
}
