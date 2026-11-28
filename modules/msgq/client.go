package msgq

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/internal/instanceconn"
	"github.com/ngnl47/tx/modules/discovery"
)

var (
	ErrSessionControlDialerNil    = errors.New("msgq: session control dialer is nil")
	ErrSessionClientNil           = errors.New("msgq: session client is nil")
	ErrSessionControlRouterClosed = errors.New("msgq: session control router is closed")
)

// SessionClient 是 Gate 借用的本地邮箱入口，邮箱由宿主管理。
type SessionClient interface {
	// OpenMailboxStream 完成本地邮箱准入，返回绑定当前 RoleID、SID、CID 的接入句柄。
	// ctx 同时约束接入等待与返回句柄的使用期。接入失败包含有限的解除接入补偿，
	// 接入错误直接返回调用方。
	// onRevoke 在撤销时先关闭调用方上行准入及传输，返回后才能确认旧接入已关闭；
	// 不应在回调中等待同一会话的 Close/Terminate，调用方仍负责最终收尾。
	OpenMailboxStream(context.Context, InitRequest, func()) (MailboxStreamSession, error)
	// TerminateSession 是按完整连接身份终止邮箱的低层入口，旧连接不能终止新接入。
	// 活动流退出使用 MailboxStreamSession.Terminate；角色级退出使用路由器的
	// TerminateLogicalSession，以协调活动接入和准入记录。
	TerminateSession(context.Context, SessionHeader) error
}

// SessionControlConnection 由控制路由器复用和关闭，仅操作已有会话。
type SessionControlConnection interface {
	SessionControlClient
	// Close 释放到目标实例的控制连接。
	Close() error
}

// SessionControlDialer 建立到邮箱所属 Gate 的控制连接。
type SessionControlDialer interface {
	// DialSessionControl 返回由路由器拥有的连接；失败返回错误，不提供可用会话。
	DialSessionControl(context.Context, discovery.Instance) (SessionControlConnection, error)
}

// NewLocalSessionClient 将进程内邮箱适配为 SessionClient。
func NewLocalSessionClient(mailbox *Server) (SessionClient, error) {
	if mailbox == nil {
		return nil, ErrServerNil
	}
	return localSessionClient{mailbox: mailbox}, nil
}

type localSessionClient struct {
	mailbox *Server
}

func (c localSessionClient) TerminateSession(ctx context.Context, header SessionHeader) error {
	return c.mailbox.TerminateSession(ctx, header)
}

func (c localSessionClient) OpenMailboxStream(ctx context.Context, request InitRequest, onRevoke func()) (MailboxStreamSession, error) {
	return openLocalMailboxSession(ctx, c.mailbox, request, onRevoke)
}

// SessionControlRouter 按角色已有归属向 Gate 发送会话控制请求。
type SessionControlRouter struct {
	serviceName string
	directory   discovery.Directory
	store       SessionStore
	dialer      SessionControlDialer

	connections *instanceconn.Cache[SessionControlConnection]
}

// NewSessionControlRouter 绑定归属与服务目录，只为已有会话定位控制端点。
func NewSessionControlRouter(serviceName string, directory discovery.Directory, store SessionStore, dialer SessionControlDialer) (*SessionControlRouter, error) {
	if serviceName == "" {
		return nil, ErrServiceNameRequired
	}
	if directory == nil {
		return nil, ErrDirectoryNil
	}
	if store == nil {
		return nil, ErrSessionStoreNil
	}
	if dialer == nil {
		return nil, ErrSessionControlDialerNil
	}
	return &SessionControlRouter{serviceName: serviceName, directory: directory, store: store, dialer: dialer, connections: instanceconn.New[SessionControlConnection](directory)}, nil
}

// Close 释放按目标实例复用的控制连接。
func (r *SessionControlRouter) Close() error {
	if r == nil {
		return nil
	}
	return r.connections.Close()
}

func (r *SessionControlRouter) connection(ctx context.Context, instance discovery.Instance) (SessionControlConnection, error) {
	client, err := r.connections.Get(ctx, instance, r.dialer.DialSessionControl)
	if errors.Is(err, instanceconn.ErrClosed) {
		return nil, ErrSessionControlRouterClosed
	}
	if errors.Is(err, instanceconn.ErrStaleInstance) {
		return nil, ErrRouteUnavailable
	}
	return client, err
}

func (c localSessionClient) TerminateLogicalSession(ctx context.Context, roleID, sessionID int64) error {
	return c.mailbox.TerminateLogicalSession(ctx, roleID, sessionID)
}
func (c localSessionClient) InspectSession(ctx context.Context, roleID int64) (AdmissionRecord, error) {
	return c.mailbox.InspectSession(ctx, roleID)
}
