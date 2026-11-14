package msgq

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MailboxStreamSession 是一条已确认接入；远端复用控制流，每个接入独占下行流。
// 普通下行与 Ack/Renew 保持单向传输，接入、解除接入和逻辑退出单独确认。
type MailboxStreamSession interface {
	// Context 表示本次接入的使用期，Cause 保留取消原因；普通关闭、撤销、断流或
	// 下行消费失败均可取消，不表示逻辑邮箱已销毁。共享流失败会影响其全部接入。
	Context() context.Context
	// Recv 等待一条下行或接入结束；由单一消费方按顺序读取，不代表客户端已收到。
	Recv() (FetchResult, error)
	// Ack 登记已校验的客户端累计水位。远端同一接入只保留一个待发项，
	// 由共享写协程上报；同值也表示活动。同进程实现直接执行裁剪。
	Ack(context.Context, int64) error
	// Renew 续期。远端成功不等待处理回执，同进程实现直接执行。
	Renew(context.Context) error
	// Close 解除本次连接绑定并保留逻辑邮箱；调用前须停止本地上行。
	// 使用独立有限期限等待解除接入确认，失败可保留句柄重试；不关闭共享连接。
	Close() error
	// Terminate 等待当前逻辑会话退出，成功后不再用于重连；调用前须停止本地上行。
	// ctx 取消或超时不证明远端未执行，不得作为退出成功。
	Terminate(context.Context) error
}

type grpcMailboxStream struct {
	ctx      context.Context
	cancel   context.CancelFunc
	client   grpc.BidiStreamingClient[msgqpb.MailboxStreamRequest, msgqpb.MailboxStreamResponse]
	requests chan *msgqpb.MailboxStreamRequest
	reopen   func(context.Context) (*grpcMailboxStream, error)

	// 按完整接入身份分派；同一 Session 重连时，旧连接仍可能等待关闭回执。
	mu       sync.Mutex
	sessions map[SessionHeader]*grpcMailboxSession
	ackQueue list.List // 每个待发接入在 FIFO 中最多占一项。
	ackReady chan struct{}

	once sync.Once
	done chan struct{}
}

type mailboxStreamOpening struct {
	done   chan struct{}
	cancel context.CancelFunc
	stream *grpcMailboxStream
	err    error
}

type grpcMailboxSession struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	stream   *grpcMailboxStream
	header   SessionHeader
	onRevoke func()

	// 接入与关闭由控制流确认；数据流由单一消费者直接读取。
	opened     chan error
	closed     chan error
	terminated chan error
	data       grpc.ServerStreamingClient[msgqpb.DownlinkResponse]
	// 仅保留本次已解码传输包的剩余消息，无后台预读或独立接收队列。
	pending []*msgqpb.FetchResponse

	// 以下 Ack 状态由原控制流的 mu 保护，不迁移到重开的流。
	latestAck  int64
	ackEntry   *list.Element
	ackStopped bool

	controlMu     sync.Mutex
	controlStream *grpcMailboxStream
	detached      bool

	// 回调和本地结束各执行一次，不持有目录锁调用外部逻辑。
	revokeOnce sync.Once
	once       sync.Once

	mu  sync.Mutex
	err error
}

func newGRPCMailboxStream(streamCtx context.Context, cancel context.CancelFunc, client msgqpb.MailboxServiceClient) (*grpcMailboxStream, error) {
	clientStream, err := client.MailboxStream(streamCtx)
	if err != nil {
		cancel()
		return nil, mailboxClientError(err)
	}
	stream := &grpcMailboxStream{
		ctx: streamCtx, cancel: cancel, client: clientStream,
		requests: make(chan *msgqpb.MailboxStreamRequest, 256), done: make(chan struct{}),
		sessions: make(map[SessionHeader]*grpcMailboxSession), ackReady: make(chan struct{}, 1),
	}
	go stream.writeLoop()
	go stream.readLoop()
	return stream, nil
}

func (c *grpcConnection) getMailboxStream(ctx context.Context) (*grpcMailboxStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.streamMu.Lock()
	if c.closed {
		c.streamMu.Unlock()
		return nil, ErrSenderClosed
	}
	if c.mailbox != nil {
		select {
		case <-c.mailbox.done:
			c.mailbox = nil
		default:
			stream := c.mailbox
			c.streamMu.Unlock()
			return stream, nil
		}
	}
	if c.closedCh == nil {
		c.closedCh = make(chan struct{})
	}
	closed := c.closedCh
	opening := c.mailboxOpening
	if opening == nil {
		streamCtx, cancel := context.WithCancel(context.Background())
		opening = &mailboxStreamOpening{done: make(chan struct{}), cancel: cancel}
		c.mailboxOpening = opening
		go c.openMailboxStream(streamCtx, opening)
	}
	c.streamMu.Unlock()
	// 建流属于连接生命周期，任一调用取消都只结束自己的等待。
	select {
	case <-opening.done:
		return opening.stream, opening.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-closed:
		return nil, ErrSenderClosed
	}
}

func (c *grpcConnection) openMailboxStream(ctx context.Context, opening *mailboxStreamOpening) {
	stream, err := newGRPCMailboxStream(ctx, opening.cancel, c.client)
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	c.mailboxOpening = nil
	if c.closed {
		err = ErrSenderClosed
		if stream != nil {
			stream.fail(err)
			stream = nil
		}
	}
	if err == nil {
		stream.reopen = c.getMailboxStream
		c.mailbox = stream
	}
	opening.stream, opening.err = stream, err
	close(opening.done)
}

func (stream *grpcMailboxStream) open(ctx context.Context, request InitRequest, onRevoke func()) (MailboxStreamSession, error) {
	if a := request.Admission; a != nil && a.Policy != RejectExisting && a.Policy != ReplaceExisting {
		return nil, ErrInvalidSession
	}
	header := request.Header
	sessionCtx, cancel := context.WithCancelCause(ctx)
	session := &grpcMailboxSession{ctx: sessionCtx, cancel: cancel, stream: stream, header: header, onRevoke: onRevoke, opened: make(chan error, 1), closed: make(chan error, 1), terminated: make(chan error, 1)}
	stream.mu.Lock()
	if err := stream.ctx.Err(); err != nil {
		stream.mu.Unlock()
		cancel(err)
		return nil, err
	}
	if _, exists := stream.sessions[header]; exists {
		stream.mu.Unlock()
		cancel(ErrSessionChanged)
		return nil, ErrSessionChanged
	}
	stream.sessions[header] = session
	stream.mu.Unlock()
	err := stream.send(ctx, &msgqpb.MailboxStreamRequest{Header: headerToProto(header), Kind: msgqpb.MailboxStreamRequest_KIND_OPEN, Init: initToProto(request)})
	if err == nil {
		select {
		case err = <-session.opened:
		case <-ctx.Done():
			err = ctx.Err()
		case <-stream.done:
			err = ErrRouteUnavailable
		}
	}
	if err != nil {
		// Open 返回成功前调用方尚未开放上行，直接撤销候选，不抢先关闭用于返回错误的 socket。
		session.finish(err)
		return nil, errors.Join(err, session.Close())
	}
	return session, nil
}

func (stream *grpcMailboxStream) send(ctx context.Context, request *msgqpb.MailboxStreamRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := stream.ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stream.done:
		return errors.New("msgq: mailbox stream is closed")
	case stream.requests <- request:
		return stream.ctx.Err()
	}
}

// writeLoop 每轮最多发送一个累计 Ack 和一个普通控制；均无待发项时休眠。
func (stream *grpcMailboxStream) writeLoop() {
	for stream.ctx.Err() == nil {
		var control *msgqpb.MailboxStreamRequest
		select {
		case control = <-stream.requests:
		default:
			select {
			case <-stream.ctx.Done():
				return
			case control = <-stream.requests:
			case <-stream.ackReady:
			}
		}
		if ack := stream.takeAck(control); ack != nil {
			if err := stream.client.Send(ack); err != nil {
				stream.fail(mailboxClientError(err))
				return
			}
		}
		if control != nil {
			if err := stream.client.Send(control); err != nil {
				stream.fail(mailboxClientError(err))
				return
			}
		}
	}
}

// 正常 CLOSE 先写本 CID 的最后水位；其余情况按 FIFO，锁外发送期间可再次登记。
func (stream *grpcMailboxStream) takeAck(control *msgqpb.MailboxStreamRequest) *msgqpb.MailboxStreamRequest {
	stream.mu.Lock()
	entry := stream.ackQueue.Front()
	if entry == nil {
		stream.mu.Unlock()
		return nil
	}
	if control.GetKind() == msgqpb.MailboxStreamRequest_KIND_CLOSE {
		session := stream.sessions[headerFromProto(control.Header)]
		if session != nil && session.stream == stream && session.ackEntry != nil {
			entry = session.ackEntry
		}
	}
	session := stream.ackQueue.Remove(entry).(*grpcMailboxSession)
	session.ackEntry = nil
	if stream.ackQueue.Len() != 0 {
		stream.wakeAckWriter()
	}
	header, ack := session.header, session.latestAck
	stream.mu.Unlock()
	return &msgqpb.MailboxStreamRequest{Header: headerToProto(header), Kind: msgqpb.MailboxStreamRequest_KIND_ACK, Ack: ack}
}

func (stream *grpcMailboxStream) wakeAckWriter() {
	select {
	case stream.ackReady <- struct{}{}:
	default:
	}
}

func (stream *grpcMailboxStream) readLoop() {
	for {
		response, err := stream.client.Recv()
		if err != nil {
			stream.fail(mailboxClientError(err))
			return
		}
		header := headerFromProto(response.GetHeader())
		stream.mu.Lock()
		session := stream.sessions[header]
		stream.mu.Unlock()
		if session == nil {
			continue
		}
		var responseErr error
		if response.GetErrorMessage() != "" {
			responseErr = mailboxClientError(status.Error(codes.Code(response.GetErrorCode()), response.GetErrorMessage()))
		}
		switch response.GetKind() {
		case msgqpb.MailboxStreamResponse_KIND_OPENED:
			select {
			case session.opened <- responseErr:
			default:
			}
			continue
		case msgqpb.MailboxStreamResponse_KIND_CLOSED:
			select {
			case session.closed <- responseErr:
			default:
			}
			continue
		case msgqpb.MailboxStreamResponse_KIND_TERMINATED:
			select {
			case session.terminated <- responseErr:
			default:
			}
			continue
		case msgqpb.MailboxStreamResponse_KIND_REVOKE:
			session.discardAcks()
			go func() {
				session.closeIngress()
				session.finish(ErrSessionChanged)
				controlCtx, cancel := context.WithTimeout(context.Background(), mailboxControlTimeout)
				defer cancel()
				_ = stream.send(controlCtx, &msgqpb.MailboxStreamRequest{Header: headerToProto(header), Kind: msgqpb.MailboxStreamRequest_KIND_DETACHED})
			}()
			continue
		}
		if responseErr == nil {
			responseErr = ErrInvalidMailboxResponse
		}
		session.finish(responseErr)
	}
}

func (stream *grpcMailboxStream) fail(err error) {
	stream.once.Do(func() {
		stream.mu.Lock()
		stream.cancel()
		close(stream.done)
		sessions := stream.sessions
		for entry := stream.ackQueue.Front(); entry != nil; entry = stream.ackQueue.Front() {
			stream.ackQueue.Remove(entry).(*grpcMailboxSession).ackEntry = nil
		}
		stream.sessions = make(map[SessionHeader]*grpcMailboxSession)
		stream.mu.Unlock()
		for _, session := range sessions {
			session.finish(err)
		}
	})
}

func (session *grpcMailboxSession) Context() context.Context { return session.ctx }

func (session *grpcMailboxSession) receiveError() error {
	if err := context.Cause(session.ctx); err != nil {
		return err
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	return session.err
}

// Recv 只在当前传输包耗尽后读下一包；慢 Socket 自然停止本 Session 的读取。
func (session *grpcMailboxSession) Recv() (FetchResult, error) {
	if message, ready, err := session.TryRecv(); ready || err != nil {
		return message, err
	}
	batch, err := session.data.Recv()
	if err == nil {
		if len(batch.GetMessages()) == 0 || len(batch.GetMessages()) > downlinkBatchMessages {
			err = ErrInvalidMailboxResponse
		}
		for _, message := range batch.GetMessages() {
			if message == nil || message.GetSeq() <= 0 {
				err = ErrInvalidMailboxResponse
				break
			}
		}
	}
	if err != nil {
		session.finish(mailboxClientError(err))
		return FetchResult{}, session.receiveError()
	}
	session.pending = batch.Messages
	message, _, err := session.TryRecv()
	return message, err
}

// TryRecv 只消费当前已解码包，不调用 gRPC Recv；与 Recv 同属单一消费方。
func (session *grpcMailboxSession) TryRecv() (FetchResult, bool, error) {
	if err := session.receiveError(); err != nil {
		session.pending = nil
		return FetchResult{}, false, err
	}
	if len(session.pending) == 0 {
		return FetchResult{}, false, nil
	}
	message := session.pending[0]
	session.pending[0] = nil
	session.pending = session.pending[1:]
	if len(session.pending) == 0 {
		session.pending = nil
	}
	return FetchResult{Seq: message.GetSeq(), Payload: message.GetPayload()}, true, nil
}

func (session *grpcMailboxSession) Ack(ctx context.Context, ack int64) error {
	stream := session.stream
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if session.ctx.Err() != nil {
		return context.Cause(session.ctx)
	}
	if err := stream.ctx.Err(); err != nil {
		return err
	}
	if session.ackStopped {
		return ErrSessionChanged
	}
	session.latestAck = max(session.latestAck, ack)
	if session.ackEntry == nil {
		session.ackEntry = stream.ackQueue.PushBack(session)
		if stream.ackQueue.Len() == 1 {
			stream.wakeAckWriter()
		}
	}
	return nil
}

// 撤销和逻辑退出后，旧句柄不能再产生 Ack。已被写协程取走的项仍携带旧 Header。
func (session *grpcMailboxSession) discardAcks() {
	stream := session.stream
	stream.mu.Lock()
	defer stream.mu.Unlock()
	session.ackStopped = true
	if session.ackEntry != nil {
		stream.ackQueue.Remove(session.ackEntry)
		session.ackEntry = nil
	}
}

func (session *grpcMailboxSession) Renew(ctx context.Context) error {
	session.mu.Lock()
	err := session.err
	session.mu.Unlock()
	if err != nil {
		return err
	}
	return session.stream.send(ctx, &msgqpb.MailboxStreamRequest{Header: headerToProto(session.header), Kind: msgqpb.MailboxStreamRequest_KIND_RENEW})
}

const mailboxControlTimeout = 5 * time.Second

func (session *grpcMailboxSession) closeIngress() {
	session.revokeOnce.Do(func() {
		if session.onRevoke != nil {
			session.onRevoke()
		}
	})
}

// Close 等待 MsgQ 记录本连接已关闭；失败保留精确接入以便重试。
// 调用方必须先停止上行；流断开不能伪装为关闭确认。
func (session *grpcMailboxSession) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), mailboxControlTimeout)
	defer cancel()
	session.controlMu.Lock()
	defer session.controlMu.Unlock()
	session.finish(context.Canceled)
	if session.detached {
		return nil
	}
	if err := session.control(ctx, msgqpb.MailboxStreamRequest_KIND_CLOSE, session.closed); err != nil {
		return err
	}
	session.detached = true
	session.remove()
	return nil
}

func (session *grpcMailboxSession) Terminate(ctx context.Context) error {
	session.controlMu.Lock()
	defer session.controlMu.Unlock()
	session.discardAcks()
	if err := session.control(ctx, msgqpb.MailboxStreamRequest_KIND_TERMINATE, session.terminated); err != nil {
		return err
	}
	session.detached = true
	session.finish(context.Canceled)
	session.remove()
	return nil
}

func (session *grpcMailboxSession) control(ctx context.Context, kind msgqpb.MailboxStreamRequest_Kind, result <-chan error) error {
	stream := session.stream
	select {
	case <-stream.done:
		if stream.reopen == nil {
			return ErrRouteUnavailable
		}
		var err error
		stream, err = stream.reopen(ctx)
		if err != nil {
			return err
		}
	default:
	}
	stream.mu.Lock()
	if err := stream.ctx.Err(); err != nil {
		stream.mu.Unlock()
		return err
	}
	if current := stream.sessions[session.header]; current != nil && current != session {
		stream.mu.Unlock()
		return ErrSessionChanged
	}
	stream.sessions[session.header] = session
	stream.mu.Unlock()
	session.controlStream = stream
	// 已解除的旧句柄仍可发送精确控制，但不能因拒绝结果重新常驻流目录。
	if session.detached {
		defer session.remove()
	}
	if err := stream.send(ctx, &msgqpb.MailboxStreamRequest{Header: headerToProto(session.header), Kind: kind}); err != nil {
		return err
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-stream.done:
		return ErrRouteUnavailable
	}
}
func (session *grpcMailboxSession) remove() {
	for _, stream := range []*grpcMailboxStream{session.stream, session.controlStream} {
		if stream != nil {
			stream.mu.Lock()
			if stream.sessions[session.header] == session {
				delete(stream.sessions, session.header)
			}
			stream.mu.Unlock()
		}
	}
}

func (session *grpcMailboxSession) finish(err error) {
	session.once.Do(func() {
		session.mu.Lock()
		session.err = err
		session.mu.Unlock()
		session.cancel(err)
	})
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

func (session *localMailboxSession) TryRecv() (FetchResult, bool, error) {
	if err := context.Cause(session.ctx); err != nil {
		return FetchResult{}, false, err
	}
	select {
	case result := <-session.items:
		if err := context.Cause(session.ctx); err != nil {
			return FetchResult{}, false, err
		}
		return result, true, nil
	default:
		return FetchResult{}, false, nil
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
