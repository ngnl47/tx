package msgq

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
)

var ErrSessionClientNil = errors.New("msgq: session client is nil")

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

func (c localSessionClient) TerminateLogicalSession(ctx context.Context, roleID, sessionID int64) error {
	return c.mailbox.TerminateLogicalSession(ctx, roleID, sessionID)
}

func (c localSessionClient) InspectSession(ctx context.Context, roleID int64) (AdmissionRecord, error) {
	return c.mailbox.InspectSession(ctx, roleID)
}

// SessionControlRouter 仅定位和控制已有会话。目录与 Unary 客户端均由调用方实例持有。
type SessionControlRouter struct {
	serviceName string
	directory   discovery.Directory
	store       SessionStore
	client      rpc.Client
}

// NewSessionControlRouter 借用同一实例的目录和客户端。会话归属决定目标，服务名限制可用的 Gate。
func NewSessionControlRouter(serviceName string, directory discovery.Directory, store SessionStore, client rpc.Client) (*SessionControlRouter, error) {
	if serviceName == "" {
		return nil, ErrServiceNameRequired
	}
	if directory == nil {
		return nil, ErrDirectoryNil
	}
	if store == nil {
		return nil, ErrSessionStoreNil
	}
	if client == nil {
		return nil, errors.New("msgq: rpc client is nil")
	}
	return &SessionControlRouter{serviceName: serviceName, directory: directory, store: store, client: client}, nil
}
