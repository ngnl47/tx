package msgq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
)

func testMailboxStream() *grpcMailboxStream {
	ctx, cancel := context.WithCancel(context.Background())
	return &grpcMailboxStream{ctx: ctx, cancel: cancel, requests: make(chan *msgqpb.MailboxStreamRequest, 256), done: make(chan struct{}), sessions: make(map[SessionHeader]*grpcMailboxSession), ackReady: make(chan struct{}, 1)}
}

func TestMailboxClosedStreamRejectsOpen(t *testing.T) {
	s := testMailboxStream()
	s.fail(errors.New("closed"))
	for i := int64(1); i <= 100; i++ {
		session, err := s.open(context.Background(), InitRequest{Header: SessionHeader{RoleID: i, SessionID: i, ConnectionID: i}}, nil)
		if err == nil {
			t.Errorf("已关闭的流仍接纳了会话 %d", i)
			session.(*grpcMailboxSession).finish(context.Canceled)
			return
		}
	}
}

func TestMailboxControlDeadlineAndLocalClose(t *testing.T) {
	s := testMailboxStream()
	defer s.fail(context.Canceled)
	item, err := openTestMailboxSession(s, context.Background(), SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1})
	if err != nil {
		t.Fatal(err)
	}
	for len(s.requests) < cap(s.requests) {
		s.requests <- &msgqpb.MailboxStreamRequest{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := item.Ack(ctx, 0); err != nil {
		t.Fatalf("控制队列已满时，登记 Ack 不应等待写入: %v", err)
	}
	cancel()
	if err := item.Ack(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消的操作仍登记 Ack: %v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- item.Close() }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("缺少远端回执，Close 应超时: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("Close 未遵守有界等待期限")
	}
	if _, err := item.Recv(); !errors.Is(err, context.Canceled) {
		t.Fatalf("关闭后仍返回消息: %v", err)
	}
}

type blockedMailboxServer struct {
	grpc.BidiStreamingServer[msgqpb.MailboxStreamRequest, msgqpb.MailboxStreamResponse]
	ctx      context.Context
	requests chan *msgqpb.MailboxStreamRequest
	sending  chan struct{}
}

func (s *blockedMailboxServer) Context() context.Context { return s.ctx }
func (s *blockedMailboxServer) Recv() (*msgqpb.MailboxStreamRequest, error) {
	select {
	case req := <-s.requests:
		return req, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}
func (s *blockedMailboxServer) Send(*msgqpb.MailboxStreamResponse) error {
	close(s.sending)
	<-s.ctx.Done()
	return s.ctx.Err()
}
func TestMailboxServerProcessesAckWhileControlSendBlocked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &testSessionStore{}, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	if err = mailbox.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	stream := &blockedMailboxServer{ctx: ctx, requests: make(chan *msgqpb.MailboxStreamRequest, 2), sending: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- (&mailboxService{mailbox: mailbox}).MailboxStream(stream) }()
	stream.requests <- &msgqpb.MailboxStreamRequest{Kind: msgqpb.MailboxStreamRequest_KIND_OPEN, Header: headerToProto(header), Init: initToProto(InitRequest{Header: header, Restore: true})}
	if _, err = mailbox.PubSession(ctx, header.SessionID, []byte("down")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stream.sending:
	case <-time.After(time.Second):
		t.Fatal("下行未开始")
	}
	// 控制回复被阻塞时，已有合法下行确认仍须处理。
	if _, err := mailbox.FetchSome(ctx, FetchSomeRequest{Header: header, Max: 1}); err != nil {
		t.Fatal(err)
	}
	stream.requests <- &msgqpb.MailboxStreamRequest{Kind: msgqpb.MailboxStreamRequest_KIND_ACK, Header: headerToProto(header), Ack: 1}
	mailbox.mu.Lock()
	session := mailbox.sessions[header.SessionID]
	mailbox.mu.Unlock()
	deadline := time.Now().Add(200 * time.Millisecond)
	for {
		session.mu.Lock()
		remaining := session.downMsgs.len()
		session.mu.Unlock()
		if remaining == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Error("控制 Send 阻塞了 Ack 处理")
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
}

func TestMailboxRemoteSlowSessionCanRestoreWithoutLosingUnackedMessages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &testSessionStore{}, MaxBacklogMessages: 128})
	if err != nil {
		t.Fatal(err)
	}
	client := startMailboxTestGRPC(t, mailbox)
	defer func() {
		if client.mailbox != nil {
			client.mailbox.fail(context.Canceled)
		}
	}()
	first := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	second := SessionHeader{RoleID: 2, SessionID: 2, ConnectionID: 1}
	for _, header := range []SessionHeader{first, second} {
		if err := client.Init(ctx, InitRequest{Header: header}); err != nil {
			t.Fatal(err)
		}
	}
	a, err := client.OpenMailboxStream(ctx, InitRequest{Header: first, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bctx, bcancel := context.WithCancel(ctx)
	defer bcancel()
	b, err := client.OpenMailboxStream(bctx, InitRequest{Header: second, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for range 65 {
		if _, err := mailbox.PubSession(ctx, first.SessionID, []byte("pending")); err != nil {
			t.Fatal(err)
		}
	}
	// 暂停读取不影响另一个会话；关闭后全部未 Ack 下行仍须可回放。
	if err := context.Cause(a.Context()); err != nil {
		t.Fatalf("窗口满不应断开慢会话: %v", err)
	}
	if _, err := mailbox.PubSession(ctx, second.SessionID, []byte("healthy")); err != nil {
		t.Fatal(err)
	}
	if message, err := b.Recv(); err != nil || string(message.Payload) != "healthy" {
		t.Fatalf("健康会话: %+v %v", message, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	first.ConnectionID++
	if err := client.Init(ctx, InitRequest{Header: first, Restore: true}); err != nil {
		t.Fatal(err)
	}
	restored, err := client.OpenMailboxStream(ctx, InitRequest{Header: first, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	for seq := int64(1); seq <= 65; seq++ {
		message, err := restored.Recv()
		if err != nil || message.Seq != seq {
			t.Fatalf("未确认下行丢失: seq=%d message=%+v err=%v", seq, message, err)
		}
	}
	bcancel()
	if _, err := b.Recv(); !errors.Is(err, context.Canceled) {
		t.Fatalf("空闲取消未退出: %v", err)
	}
	if _, err := mailbox.PubSession(ctx, first.SessionID, []byte("still alive")); err != nil {
		t.Fatal(err)
	}
	if message, err := restored.Recv(); err != nil || message.Seq != 66 {
		t.Fatalf("另一会话取消影响恢复后的会话: %+v %v", message, err)
	}
}

func TestMailboxOpenAndFailureHaveOneLifecycleBoundary(t *testing.T) {
	for range 100 {
		stream := testMailboxStream()
		ready := make(chan struct{})
		finished := make(chan struct{})
		go func() { <-ready; stream.fail(context.Canceled); close(finished) }()
		close(ready)
		session, err := stream.open(context.Background(), InitRequest{Header: SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}}, nil)
		<-finished
		if err == nil {
			if _, err = session.Recv(); err == nil {
				t.Fatal("关闭后会话仍返回成功")
			}
		}
		stream.mu.Lock()
		remaining := len(stream.sessions)
		stream.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("关闭后遗留 %d 个会话", remaining)
		}
	}
}

type expiringFetchStore struct {
	testSessionStore

	calls atomic.Int64

	fetchContext chan context.Context
}

func (*expiringFetchStore) leaseRefreshInterval() time.Duration { return time.Nanosecond }
func (store *expiringFetchStore) Refresh(ctx context.Context, _ SessionBinding) (bool, error) {
	if store.calls.Add(1) == 2 {
		store.fetchContext <- ctx
		return false, nil
	}
	return true, nil
}
func TestMailboxServerReclaimsExpiredSubscription(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	store := &expiringFetchStore{fetchContext: make(chan context.Context, 1)}
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	header := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	if err = mailbox.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	client := startMailboxTestGRPC(t, mailbox)
	session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: true}, nil)
	// 过期可发生在绑定 Header 前后，二者都必须终止对应读取上下文。
	if err != nil && !errors.Is(err, ErrSessionChanged) {
		t.Fatal(err)
	}
	if session != nil {
		defer session.Close()
	}
	select {
	case fetchCtx := <-store.fetchContext:
		select {
		case <-fetchCtx.Done():
		case <-time.After(100 * time.Millisecond):
			t.Fatal("读取者结束后订阅 Context 未回收")
		}
	case <-ctx.Done():
		t.Fatal("未触发过期读取")
	}
}

func openTestMailboxSession(stream *grpcMailboxStream, ctx context.Context, header SessionHeader) (MailboxStreamSession, error) {
	go func() {
		select {
		case <-stream.requests:
			stream.mu.Lock()
			session := stream.sessions[header]
			stream.mu.Unlock()
			if session != nil {
				session.opened <- nil
			}
		case <-stream.done:
		}
	}()
	return stream.open(ctx, InitRequest{Header: header}, nil)
}

// 重开的流可能在取得句柄与登记 CLOSE 之间结束；旧 CID 不得重新进入已清空的接入表。
func TestMailboxCloseCannotRegisterOnFailedReplacementStream(t *testing.T) {
	original := testMailboxStream()
	session, err := openTestMailboxSession(original, t.Context(), SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3})
	if err != nil {
		t.Fatal(err)
	}
	replacement := testMailboxStream()
	original.reopen = func(context.Context) (*grpcMailboxStream, error) {
		replacement.fail(context.Canceled)
		return replacement, nil
	}
	original.fail(context.Canceled)
	if err = session.Close(); err == nil {
		t.Fatal("流失败不能代替 CLOSED")
	}
	replacement.mu.Lock()
	defer replacement.mu.Unlock()
	if len(replacement.sessions) != 0 {
		t.Fatal("旧 CID 重新登记到了已关闭的控制流")
	}
}
