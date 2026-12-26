package call

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/tracing"
)

// GateRoutes 在装配期为同一个 Kind 的玩家入口准备只读的拒绝响应。
// 方法和身份校验由框架固定，业务 Handler 与业务错误处理仍在 Actor 内执行。
type GateRoutes struct {
	kind    *actor.Kind
	bound   bool
	replies map[error]actor.Message
}

// PrepareGateRoutes 只在注册时运行项目编码器。同一 Kind 的所有方法共用结果。
// 编码器只提供响应路由和正文，原连接和请求序号由框架填写。
func PrepareGateRoutes(kind *actor.Kind, bound bool, encode func(error) (actor.Message, error)) (*GateRoutes, error) {
	if kind == nil || encode == nil {
		return nil, errors.New("actor: missing Gate kind or rejection encoder")
	}
	missing := actorruntime.ErrNotFoundActor
	if bound {
		missing = actorruntime.ErrNotBindActor
	}
	replies := make(map[error]actor.Message)
	for _, cause := range []error{
		missing, actorruntime.ErrInvalidRoutes, actorruntime.ErrNodeBusy, actorruntime.ErrNodeShutdown,
		actorruntime.ErrActorNotStarted, actorruntime.ErrActorMailboxFull, context.Canceled, context.DeadlineExceeded,
	} {
		m, err := encode(cause)
		if err != nil {
			return nil, fmt.Errorf("actor: encode Gate rejection for %v: %w", cause, err)
		}
		// 编码器可复用临时缓冲，装配结束后读者不能继续借用它。
		m.Data = bytes.Clone(m.Data)
		replies[cause] = m
	}
	return &GateRoutes{kind: kind, bound: bound, replies: replies}, nil
}

func (g *GateRoutes) reply(c actor.Context, cause error) error {
	m, ok := g.replies[cause]
	if !ok {
		return cause
	}
	m.Seq = c.Seq()
	return c.Reply(m)
}

// Expose 仅开放经生成声明选择的玩家入口，不授权额外的项目前后处理。
func (g *GateRoutes) Expose(route int32, stateful bool, method *metrics.ActorMethod) error {
	opts := actor.RouteOptions{Stateful: stateful, Authorized: true}
	return actorruntime.ExposeStatic(g.kind, route, opts, g.bound, gateAdmission(method, g.reply))
}

// gateAdmission 让有序入口与直入共用同一套来源、指标和根段结算。
func gateAdmission(method *metrics.ActorMethod, fail func(actor.Context, error) error) actorruntime.Admission {
	return actorruntime.Admission{
		Enter: func(c actor.Context) error {
			err := Enter(c, Client)
			if err != nil {
				method.On(metrics.Gate).Failed(metrics.Source)
			}
			return err
		},
		Reject: func(c actor.Context, err error) {
			method.On(metrics.Gate).Failed(metrics.Delivery)
			HandleGate(c, method, func(actor.Context) ([]byte, error) { return nil, err }, fail)
		},
		Discard: func(c actor.Context) {
			method.On(metrics.Gate).Failed(metrics.Delivery)
			if stamp, ok := c.Context().Value(sourceKey{}).(*gateEntry); ok && stamp.span != nil {
				stamp.span.SetName("Gate " + method.Command)
				tracing.Abort(stamp.span)
			}
		},
	}
}

// ExposeTell 只根据目标实体投递。来源或入箱失败在接收方计数，不发送错误响应。
func ExposeTell(kind *actor.Kind, route int32, method *metrics.ActorMethod) error {
	return actorruntime.ExposeStatic(kind, route, actor.RouteOptions{Internal: true}, false, actorruntime.Admission{
		Enter: func(c actor.Context) error {
			err := Enter(c, Cluster)
			if err != nil {
				method.On(metrics.Tell).Failed(metrics.Source)
			}
			return err
		},
		Reject: func(actor.Context, error) { method.On(metrics.Tell).Failed(metrics.Delivery) },
	})
}
