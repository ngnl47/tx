// Package agent 提供 Due Gate 使用的账号验票契约、会话身份和 WebSocket Origin 校验。
//
// 连接与业务收发由 Due 管理，本包不再创建监听器、执行 Serve 循环或定义线上帧。
package agent

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/modules/msgq"
	"github.com/ngnl47/tx/protocol"
)

var (
	ErrInvalidIdentity = errors.New("agent: invalid identity")
	ErrFrameTooLarge   = errors.New("agent: frame is too large")
	// ErrSessionEnded 表示票据已永久失效，客户端应重新登录。
	ErrSessionEnded = errors.New("agent: session has ended")
)

// Identity 是 Agent 为当前连接构造的可信会话身份。
type Identity = protocol.SessionIdentity

// AuthRequest 是握手传入项目身份解析回调的输入。
type AuthRequest struct {
	Token   []byte
	Restore bool
	Ack     int64
	// Logout 只验证并结束原会话，不建立新的邮箱或物理业务接入。
	Logout bool
}

// AuthResult 由项目验票返回可信身份和准入授权；Admission 不进入业务消息头。
type AuthResult struct {
	protocol.SessionPrincipal
	Admission *msgq.SessionAdmission
}

// AccountAccess 验证首次握手的账号票据，返回只属于本连接的账号操作入口。
type AccountAccess func(context.Context, []byte) (AccountCommands, error)

// AccountCommands 串行处理选角前请求。普通结果只回当前连接，成功选角交给 MsgQ 接纳。
// 项目通过普通结果表达可继续操作的业务拒绝；返回 error 结束本连接。
type AccountCommands func(context.Context, []byte) (reply []byte, selected *RoleSelection, err error)

// RoleSelection 绑定一次选角取得的会话身份。恢复凭据仅在 MsgQ 确认后随 Ready 发给客户端。
type RoleSelection struct {
	AuthResult
	RecoveryCredential []byte
}

// IdentityResolver 将项目不透明握手数据解析为已认证的会话主体。
// 它可以校验 token，也可以消费上游已认证的可信凭据。
type IdentityResolver interface {
	// ResolveIdentity 返回可信身份；成功仅表示验票通过，不表示 MsgQ 已接纳。
	// 不同连接可并发调用；永久失效可返回 ErrSessionEnded，普通错误不解释为永久失效。
	ResolveIdentity(context.Context, AuthRequest) (AuthResult, error)
}

// IdentityResolverFunc 适合以内联函数实现 IdentityResolver。
type IdentityResolverFunc func(context.Context, AuthRequest) (AuthResult, error)

func (f IdentityResolverFunc) ResolveIdentity(ctx context.Context, request AuthRequest) (AuthResult, error) {
	return f(ctx, request)
}
