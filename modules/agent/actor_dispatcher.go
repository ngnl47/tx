package agent

import (
	"context"
	"errors"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	txactor "github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultActorDispatchTimeout = 5 * time.Second

var (
	ErrActorTellerNil              = errors.New("agent: actor teller is nil")
	ErrActorDispatchResolverNil    = errors.New("agent: actor dispatch resolver is nil")
	ErrActorTargetNil              = errors.New("agent: actor identity is empty")
	ErrInvalidActorDispatchTimeout = errors.New("agent: actor dispatch timeout is invalid")
)

// ActorDispatch 只包含业务身份与信封，物理归属由框架解析。
type ActorDispatch struct {
	Target   txactor.Identity
	Delivery txactor.Delivery
}

// ActorDispatchResolver 按生成命令元数据和认证身份选择实体。
type ActorDispatchResolver interface {
	ResolveActorDispatch(context.Context, DispatchRequest) (ActorDispatch, error)
}
type ActorDispatchResolverFunc func(context.Context, DispatchRequest) (ActorDispatch, error)

func (f ActorDispatchResolverFunc) ResolveActorDispatch(ctx context.Context, r DispatchRequest) (ActorDispatch, error) {
	return f(ctx, r)
}

// ActorDispatcherOptions 的 Teller 应使用 CModActorDirect 提供的 gRPC 投递视图。
type ActorDispatcherOptions struct {
	// Teller 必须提供；内置直连投递成功只表示本地发送队列接纳。
	Teller txactor.Teller
	// Resolver 必须提供，用于解析业务身份和投递信封。
	Resolver ActorDispatchResolver
	// DispatchTimeout 仅限制身份解析后的投递；负数非法，零值使用默认 5 秒。
	DispatchTimeout time.Duration
}

// NewActorDispatcher 校验业务路由后投递上行；目标暂时拒绝时返回带原始原因的 ErrUplinkDropped。
func NewActorDispatcher(o ActorDispatcherOptions) (Dispatcher, error) {
	if o.Teller == nil {
		return nil, ErrActorTellerNil
	}
	if o.Resolver == nil {
		return nil, ErrActorDispatchResolverNil
	}
	if o.DispatchTimeout < 0 {
		return nil, ErrInvalidActorDispatchTimeout
	}
	if o.DispatchTimeout == 0 {
		o.DispatchTimeout = defaultActorDispatchTimeout
	}
	return DispatchFunc(func(ctx context.Context, r DispatchRequest) error {
		d, err := o.Resolver.ResolveActorDispatch(ctx, r)
		if err != nil {
			return err
		}
		if d.Target.Type == "" || d.Target.ID == "" {
			return ErrActorTargetNil
		}
		d.Delivery.Identity = &r.Identity
		d.Delivery.Origin = txactor.OriginClient
		dispatch, cancel := context.WithTimeout(ctx, o.DispatchTimeout)
		defer cancel()
		err = o.Teller.Tell(dispatch, d.Target, d.Delivery)
		if err == nil {
			return nil
		}
		if sessionErr := ctx.Err(); sessionErr != nil {
			return sessionErr
		}
		// 发送器已确认额度不足时，单帧期限到达仍按队满处理。
		if dispatchErr := dispatch.Err(); dispatchErr != nil && !errors.Is(err, rpc.ErrTellQueueFull) {
			return dispatchErr
		}
		if targetRejectsUplink(err) {
			return errors.Join(ErrUplinkDropped, err)
		}
		return err
	}), nil
}

func targetRejectsUplink(err error) bool {
	for _, cause := range [...]error{
		rpc.ErrTellQueueFull, txactor.ErrMailboxFull,
		rpc.ErrRouteUnavailable, discovery.ErrSlotRuntimeUnavailable, discovery.ErrSlotNotFound, discovery.ErrSlotReleased,
		txactor.ErrRuntimeDraining, txactor.ErrCapacity, txactor.ErrDeactivated, lifecycle.ErrDraining, lifecycle.ErrNotReady,
	} {
		if errors.Is(err, cause) {
			return true
		}
	}
	return status.Code(err) == codes.Unavailable
}
