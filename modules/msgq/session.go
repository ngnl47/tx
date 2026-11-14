// Package msgq 提供会话下行邮箱、角色归属与接入协调。
//
// Server 持有内存邮箱；SessionClientRouter 定位 owner 并管理共享连接，
// Agent 借用 SessionClient，通过 OpenMailboxStream 取得已确认的 MailboxStreamSession。
// 接入、关闭和逻辑终止有各自的确认边界；Ack/Renew 复用控制流，下行由各接入的独立数据流承载。
// 普通连接关闭保留邮箱供恢复；Redis 保存归属与准入记录，不保存下行编码载荷。
package msgq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/maypok86/otter/v2"
	"github.com/ngnl47/tx/modules/discovery"
	"golang.org/x/sync/singleflight"
)

var (
	// ErrServiceNameRequired 表示项目未指定目标邮箱服务名。
	ErrServiceNameRequired = errors.New("msgq: target service name is required")
	ErrDirectoryNil        = errors.New("msgq: service directory is nil")
	ErrSessionStoreNil     = errors.New("msgq: session store is nil")
	ErrInvalidSession      = errors.New("msgq: invalid session binding")
	ErrSessionOffline      = errors.New("msgq: session is offline")
	// ErrRoleBindingChanged 表示角色归属校验失败，尚未向任何邮箱投递，可重新寻址。
	ErrRoleBindingChanged           = fmt.Errorf("msgq: role binding changed: %w", ErrSessionChanged)
	ErrSessionChanged               = errors.New("msgq: session has changed")
	ErrRouteUnavailable             = errors.New("msgq: session instance is unavailable")
	ErrServerNil                    = errors.New("msgq: server is nil")
	ErrInvalidServer                = errors.New("msgq: invalid server options")
	ErrInvalidHeader                = errors.New("msgq: invalid session header")
	ErrDownMsgAcknowledgement       = errors.New("msgq: DownMsg acknowledgement is invalid")
	ErrDownMsgOverflow              = errors.New("msgq: DownMsg queue is full")
	ErrInvalidTopic                 = errors.New("msgq: invalid topic")
	ErrLifecycleNil                 = errors.New("msgq: lifecycle context is nil")
	ErrDeadSessionTerminatorRunning = errors.New("msgq: dead session terminator is already running")
)

// SessionBinding 记录一个角色会话当前归属的消息服务实例。
type SessionBinding struct {
	RoleID       int64
	SessionID    int64
	ConnectionID int64
	InstanceID   string
}

// Validate 校验绑定能否安全标识一个活动会话。
func (b SessionBinding) Validate() error {
	if b.RoleID <= 0 || b.SessionID <= 0 || b.ConnectionID <= 0 || !validValue(b.InstanceID) {
		return ErrInvalidSession
	}
	return nil
}

// SessionStore 持久化角色归属租约和精确会话绑定。
type SessionStore interface {
	RoleStore
	Create(ctx context.Context, binding SessionBinding) (created bool, err error)
	Rebind(ctx context.Context, expected, replacement SessionBinding) (rebound bool, err error)
	Find(ctx context.Context, sessionID int64) (binding SessionBinding, found bool, err error)
	Refresh(ctx context.Context, binding SessionBinding) (refreshed bool, err error)
	Unbind(ctx context.Context, binding SessionBinding) (removed bool, err error)
}

// SessionTarget 是一次会话投递所需的绑定和目标实例。
type SessionTarget struct {
	Binding  SessionBinding
	Instance discovery.Instance
}

// mailboxRoute 只缓存同一逻辑会话内稳定的角色和宿主，重连更换 CID 不影响选流。
type mailboxRoute struct {
	roleID     int64
	instanceID string
}

// SessionRouter 将精确会话解析为唯一的消息服务归属实例。
type SessionRouter struct {
	serviceName string
	directory   discovery.Directory
	store       SessionStore
	mailboxes   *otter.Cache[int64, mailboxRoute]
	loads       singleflight.Group
}

// NewSessionRouter 创建会话路由器，maximumSize 限制精确下行的邮箱归属缓存容量。
func NewSessionRouter(serviceName string, directory discovery.Directory, store SessionStore, maximumSize int) (*SessionRouter, error) {
	if serviceName == "" {
		return nil, ErrServiceNameRequired
	}
	if directory == nil {
		return nil, ErrDirectoryNil
	}
	if store == nil {
		return nil, ErrSessionStoreNil
	}
	if maximumSize <= 0 {
		return nil, ErrInvalidSessionOptions
	}
	cache, err := otter.New(&otter.Options[int64, mailboxRoute]{MaximumSize: maximumSize, InitialCapacity: min(maximumSize, 16)})
	if err != nil {
		return nil, err
	}
	return &SessionRouter{serviceName: serviceName, directory: directory, store: store, mailboxes: cache}, nil
}

// ResolveMailbox 缓存逻辑 Session 的 MsgQ 实例，不缓存物理 ConnectionID。
// 同一 Session 不跨 MsgQ 迁移；MsgQ 丢失邮箱后须建立新 Session。
func (r *SessionRouter) ResolveMailbox(ctx context.Context, sessionID int64) (discovery.Instance, error) {
	instance, _, err := r.resolveMailbox(ctx, sessionID)
	return instance, err
}

func (r *SessionRouter) resolveMailbox(ctx context.Context, sessionID int64) (discovery.Instance, int64, error) {
	if sessionID <= 0 {
		return discovery.Instance{}, 0, ErrInvalidSession
	}
	if err := ctx.Err(); err != nil {
		return discovery.Instance{}, 0, err
	}
	route, found := r.mailboxes.GetIfPresent(sessionID)
	if !found {
		loaded := r.loads.DoChan(strconv.FormatInt(sessionID, 10), func() (any, error) {
			if current, found := r.mailboxes.GetIfPresent(sessionID); found {
				return current, nil
			}
			target, err := r.ResolveSession(ctx, sessionID)
			if err != nil {
				return nil, err
			}
			entry := mailboxRoute{roleID: target.Binding.RoleID, instanceID: target.Instance.ID}
			r.mailboxes.Set(sessionID, entry)
			return entry, nil
		})
		select {
		case <-ctx.Done():
			return discovery.Instance{}, 0, ctx.Err()
		case result := <-loaded:
			if result.Err != nil {
				return discovery.Instance{}, 0, result.Err
			}
			route = result.Val.(mailboxRoute)
		}
	}
	instance, found := r.directory.LookupInstance(route.instanceID)
	if !found || instance.Status != discovery.StatusRunning || !providesService(instance, r.serviceName) {
		r.invalidateMailbox(sessionID, route.instanceID)
		return discovery.Instance{}, 0, ErrRouteUnavailable
	}
	return instance, route.roleID, nil
}

func (r *SessionRouter) invalidateMailbox(sessionID int64, instanceID string) {
	r.mailboxes.Compute(sessionID, func(current mailboxRoute, found bool) (mailboxRoute, otter.ComputeOp) {
		if found && current.instanceID == instanceID {
			return current, otter.InvalidateOp
		}
		return current, otter.CancelOp
	})
}

// ResolveSession 按 SessionID 只读解析精确会话归属。
func (r *SessionRouter) ResolveSession(ctx context.Context, sessionID int64) (SessionTarget, error) {
	if r == nil || r.directory == nil {
		return SessionTarget{}, ErrDirectoryNil
	}
	if r.store == nil {
		return SessionTarget{}, ErrSessionStoreNil
	}
	if sessionID <= 0 {
		return SessionTarget{}, ErrInvalidSession
	}
	binding, found, err := r.store.Find(ctx, sessionID)
	if err != nil {
		return SessionTarget{}, err
	}
	if !found || binding.Validate() != nil || binding.SessionID != sessionID {
		return SessionTarget{}, ErrSessionOffline
	}
	return r.resolveBinding(binding)
}

func (r *SessionRouter) resolveBinding(binding SessionBinding) (SessionTarget, error) {
	instance, found := r.directory.LookupInstance(binding.InstanceID)
	if !found || !providesService(instance, r.serviceName) {
		return SessionTarget{}, ErrRouteUnavailable
	}
	return SessionTarget{Binding: binding, Instance: instance}, nil
}

func validValue(value string) bool {
	return value != "" && value == strings.TrimSpace(value)
}

func providesService(instance discovery.Instance, service string) bool {
	for _, value := range instance.Services {
		if value == service {
			return true
		}
	}
	return false
}
