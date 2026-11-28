package msgq

import (
	"context"
	"errors"
	"sync"
	"time"
)

const mailboxControlTimeout = 5 * time.Second

// MailboxStreamSession 是 Gate 本地邮箱与一个 CID 的接入绑定。
type MailboxStreamSession interface {
	// Context 随当前接入结束而取消，取消原因可通过 context.Cause 获取。
	Context() context.Context
	// Recv 由单一读取方按序取得下行；客户端确认通过 Ack 单独提交。
	Recv() (FetchResult, error)
	// Ack 校验当前连接身份并按累计水位裁剪；重复水位也可续期。
	Ack(context.Context, int64) error
	// Renew 为当前绑定续期。
	Renew(context.Context) error
	// Close 解除当前接入，原 SID 的未确认消息留待恢复。
	Close() error
	// Terminate 结束当前逻辑会话。宿主应先关闭该连接的上行准入。
	Terminate(context.Context) error
}

type localMailboxSession struct {
	mailbox *Server
	header  SessionHeader
	ctx     context.Context
	cancel  context.CancelCauseFunc
	items   chan FetchResult
}

func (session *localMailboxSession) Context() context.Context { return session.ctx }

func (session *localMailboxSession) Recv() (FetchResult, error) {
	select {
	case result := <-session.items:
		if err := context.Cause(session.ctx); err != nil {
			return FetchResult{}, err
		}
		return result, nil
	case <-session.ctx.Done():
		return FetchResult{}, context.Cause(session.ctx)
	}
}

func (session *localMailboxSession) Ack(ctx context.Context, ack int64) error {
	return session.mailbox.Confirm(ctx, ConfirmRequest{Header: session.header, Ack: ack})
}

func (session *localMailboxSession) Renew(ctx context.Context) error {
	return session.mailbox.Touch(ctx, TouchRequest{Header: session.header})
}

func (session *localMailboxSession) Close() error {
	session.cancel(context.Canceled)
	ctx, cancel := context.WithTimeout(context.Background(), mailboxControlTimeout)
	defer cancel()
	return session.mailbox.detachAttachment(ctx, session.header)
}
func (session *localMailboxSession) Terminate(ctx context.Context) error {
	session.cancel(context.Canceled)
	if err := session.mailbox.detachAttachment(ctx, session.header); err != nil {
		return err
	}
	return session.mailbox.terminateAttachedSession(ctx, session.header)
}

func openLocalMailboxSession(ctx context.Context, mailbox *Server, request InitRequest, onRevoke func()) (MailboxStreamSession, error) {
	// 先登记可撤销接入，初始化成功后才启动下行读取。
	sessionCtx, cancel := context.WithCancelCause(ctx)
	session := &localMailboxSession{mailbox: mailbox, header: request.Header, ctx: sessionCtx, cancel: cancel, items: make(chan FetchResult, 1)}
	attachment := &mailboxAttachment{header: request.Header, restore: request.Restore, detached: make(chan struct{})}
	var revokeOnce sync.Once
	closure := make(chan struct{})
	attachment.revoke = func(opCtx context.Context) error {
		revokeOnce.Do(func() {
			go func() {
				if onRevoke != nil {
					onRevoke()
				}
				session.cancel(ErrSessionChanged)
				close(closure)
			}()
		})
		select {
		case <-closure:
			return mailbox.detachAttachment(opCtx, request.Header)
		case <-opCtx.Done():
			return opCtx.Err()
		}
	}
	if err := mailbox.openAttachment(ctx, request, attachment); err != nil {
		cancel(err)
		controlCtx, stop := context.WithTimeout(context.Background(), mailboxControlTimeout)
		defer stop()
		return nil, errors.Join(err, mailbox.detachFailedAttachment(controlCtx, attachment))
	}
	go session.fetchLoop()
	return session, nil
}
func (session *localMailboxSession) fetchLoop() {
	for {
		batch, err := session.mailbox.FetchSome(session.ctx, FetchSomeRequest{Header: session.header, Max: 1})
		if err != nil {
			session.cancel(err)
			return
		}
		select {
		case session.items <- batch.Messages[0]:
		case <-session.ctx.Done():
			return
		}
	}
}

func (s *Server) terminateAttachedSession(ctx context.Context, header SessionHeader) error {
	if store, ok := s.store.(AdmissionStore); ok {
		finish, err := s.beginAdmission(ctx, header.RoleID)
		if err != nil {
			return err
		}
		defer finish()
		record, err := store.LoadAdmission(ctx, header.RoleID)
		if err != nil {
			return err
		}
		if record.SessionID == header.SessionID {
			if record.Header != header {
				return ErrSessionChanged
			}
			return s.terminateLogicalSession(ctx, header.RoleID, header.SessionID)
		}
	}
	return s.TerminateSession(ctx, header)
}
