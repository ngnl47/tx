// Package msgq 提供会话下行邮箱、角色归属与接入协调。
//
// Gate 内的 Server 持有邮箱。当前 CID 通过本地句柄读取下行、提交累计 Ack 和续期。
// 短断后可凭原 SID 和最后 Ack 恢复未确认的下行。Redis 保存归属与接入记录。
// 业务下行经 Due 进入 Gate 的本地邮箱，跨 Gate 撤销由 SessionControlRouter 定向到旧宿主。
package msgq

import (
	"context"
	"errors"
	"fmt"

	"strings"

	"github.com/ngnl47/tx/modules/discovery"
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
