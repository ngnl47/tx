package msgq

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 控制 OPEN 成功不是数据流已绑定；独立 RPC 必须单独确认绑定，且同一接入不能绑定两次。
func TestMailboxDownlinkRequiresOpenedAttachment(t *testing.T) {
	mailbox, service, client := startMailboxDownlinkTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	control := openMailboxControlTest(t, ctx, client, header)
	data, err := client.Downlink(ctx, headerToProto(header))
	if err != nil {
		t.Fatal(err)
	}
	bound, err := data.Header()
	if err != nil || len(bound.Get(mailboxBoundMetadata)) != 1 || bound.Get(mailboxBoundMetadata)[0] != "1" {
		t.Fatalf("独立流未确认绑定: header=%v err=%v", bound, err)
	}
	duplicate, err := client.Downlink(ctx, headerToProto(header))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := duplicate.Recv(); !errors.Is(mailboxClientError(err), ErrSessionChanged) {
		t.Fatalf("重复绑定未拒绝: %v", err)
	}
	if _, err := mailbox.PubSession(ctx, header.SessionID, []byte("message")); err != nil {
		t.Fatal(err)
	}
	message, err := data.Recv()
	if err != nil || len(message.GetMessages()) != 1 || message.Messages[0].GetSeq() != 1 || string(message.Messages[0].GetPayload()) != "message" {
		t.Fatalf("独立下行: %v %v", message, err)
	}
	if err := control.Send(&msgqpb.MailboxStreamRequest{Kind: msgqpb.MailboxStreamRequest_KIND_CLOSE, Header: headerToProto(header)}); err != nil {
		t.Fatal(err)
	}
	closed, err := control.Recv()
	if err != nil || closed.GetKind() != msgqpb.MailboxStreamResponse_KIND_CLOSED || closed.GetErrorMessage() != "" {
		t.Fatalf("关闭确认: %v %v", closed, err)
	}
	if _, err := data.Recv(); err == nil {
		t.Fatal("关闭控制接入后独立数据流仍存活")
	}
	service.attachmentsMu.Lock()
	remaining := len(service.attachments)
	service.attachmentsMu.Unlock()
	if remaining != 0 {
		t.Fatalf("关闭后残留接入: %d", remaining)
	}
	if _, exists := mailbox.lookup(header.SessionID); !exists {
		t.Fatal("普通关闭删除了逻辑邮箱")
	}
}

// 两条 RPC 独立取消：数据流失败必须通知仍存活的控制流，由 Agent 关闭当前物理连接。
func TestMailboxDownlinkFailureNotifiesControl(t *testing.T) {
	mailbox, _, client := startMailboxDownlinkTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	control := openMailboxControlTest(t, ctx, client, header)
	dataCtx, stopData := context.WithCancel(ctx)
	data, err := client.Downlink(dataCtx, headerToProto(header))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.Header(); err != nil {
		t.Fatal(err)
	}
	stopData()
	failed, err := control.Recv()
	if err != nil || failed.GetKind() != msgqpb.MailboxStreamResponse_KIND_ERROR || failed.GetErrorMessage() == "" {
		t.Fatalf("未通知控制流: %v %v", failed, err)
	}
	if codes.Code(failed.GetErrorCode()) != codes.Canceled {
		t.Fatalf("数据取消被改写为其他错误: %v", failed)
	}
	if err := control.Send(&msgqpb.MailboxStreamRequest{Kind: msgqpb.MailboxStreamRequest_KIND_CLOSE, Header: headerToProto(header)}); err != nil {
		t.Fatal(err)
	}
	closed, err := control.Recv()
	if err != nil || closed.GetKind() != msgqpb.MailboxStreamResponse_KIND_CLOSED {
		t.Fatalf("数据失败破坏关闭确认: %v %v", closed, err)
	}
	if _, exists := mailbox.lookup(header.SessionID); !exists {
		t.Fatal("数据失败删除了逻辑邮箱")
	}
}

type failedDownlinkTransport struct {
	grpc.ServerStream
	ctx context.Context
	err error
}

func (s *failedDownlinkTransport) Context() context.Context            { return s.ctx }
func (s *failedDownlinkTransport) SendHeader(metadata.MD) error        { return nil }
func (s *failedDownlinkTransport) Send(*msgqpb.DownlinkResponse) error { return s.err }

// 数据传输已有 gRPC 状态时，数据 RPC 和控制通知必须保留同一错误类别。
func TestMailboxDownlinkPreservesTransportFailure(t *testing.T) {
	mailbox, service, client := startMailboxDownlinkTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	control := openMailboxControlTest(t, ctx, client, header)
	if _, err := mailbox.PubSession(ctx, header.SessionID, []byte("message")); err != nil {
		t.Fatal(err)
	}
	want := status.Error(codes.Unavailable, "数据传输结束")
	err := service.Downlink(headerToProto(header), &failedDownlinkTransport{ctx: ctx, err: want})
	if status.Code(err) != codes.Unavailable || err.Error() != want.Error() {
		t.Fatalf("数据错误被改写: %v", err)
	}
	failed, err := control.Recv()
	if err != nil || codes.Code(failed.GetErrorCode()) != codes.Unavailable || failed.GetErrorMessage() != want.Error() {
		t.Fatalf("控制错误被改写: %v %v", failed, err)
	}
}

// 控制 RPC 结束必须终止其数据流，不能让独立流继续持有已退出控制接入。
func TestMailboxControlEndCancelsDownlink(t *testing.T) {
	mailbox, _, client := startMailboxDownlinkTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	controlCtx, stopControl := context.WithCancel(ctx)
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	openMailboxControlTest(t, controlCtx, client, header)
	data, err := client.Downlink(ctx, headerToProto(header))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.Header(); err != nil {
		t.Fatal(err)
	}
	stopControl()
	if _, err := data.Recv(); err == nil {
		t.Fatal("控制退出后数据流仍存活")
	}
	if _, exists := mailbox.lookup(header.SessionID); !exists {
		t.Fatal("控制退出删除了逻辑邮箱")
	}
}

func openMailboxControlTest(t *testing.T, ctx context.Context, client msgqpb.MailboxServiceClient, header SessionHeader) grpc.BidiStreamingClient[msgqpb.MailboxStreamRequest, msgqpb.MailboxStreamResponse] {
	t.Helper()
	control, err := client.MailboxStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := control.Send(&msgqpb.MailboxStreamRequest{Kind: msgqpb.MailboxStreamRequest_KIND_OPEN, Header: headerToProto(header), Init: initToProto(InitRequest{Header: header})}); err != nil {
		t.Fatal(err)
	}
	opened, err := control.Recv()
	if err != nil || opened.GetKind() != msgqpb.MailboxStreamResponse_KIND_OPENED || opened.GetErrorMessage() != "" {
		t.Fatalf("接入失败: %v %v", opened, err)
	}
	return control
}

func startMailboxDownlinkTest(t *testing.T) (*Server, *mailboxService, msgqpb.MailboxServiceClient) {
	t.Helper()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-data", Store: &testSessionStore{}, MaxBacklogMessages: 1024, MaxBacklogBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	service := &mailboxService{mailbox: mailbox}
	msgqpb.RegisterMailboxServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return mailbox, service, msgqpb.NewMailboxServiceClient(conn)
}
