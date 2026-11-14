package msgq

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

// 控制接纳不能冒充数据接入：并发流额度不足时，不得提前返回给 Agent 发 Ready。
func TestDownlinkAdmissionWaitsForDataBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, service, client := startDownlinkLifecycle(t, grpc.MaxConcurrentStreams(2))
	first, err := client.OpenMailboxStream(ctx, InitRequest{Header: SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	opening, finish := context.WithTimeout(ctx, 100*time.Millisecond)
	defer finish()
	second, err := client.OpenMailboxStream(opening, InitRequest{Header: SessionHeader{RoleID: 2, SessionID: 2, ConnectionID: 1}}, nil)
	if second != nil {
		_ = second.Close()
	}
	if second != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("数据流未建立即接入成功: session=%v err=%v", second, err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	waitDownlinkRecords(t, ctx, service, client)
	// 失败的半接入已清理；释放流额度后可恢复同一邮箱。
	second, err = client.OpenMailboxStream(ctx, InitRequest{Header: SessionHeader{RoleID: 2, SessionID: 2, ConnectionID: 2}, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func startDownlinkLifecycle(t testing.TB, options ...grpc.ServerOption) (*Server, *mailboxService, *grpcConnection) {
	t.Helper()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-lifecycle", Store: &testSessionStore{}, MaxBacklogMessages: 1024, MaxBacklogBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(options...)
	service := &mailboxService{mailbox: mailbox}
	msgqpb.RegisterMailboxServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	transport, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStaticStreamWindowSize(64<<10), grpc.WithStaticConnWindowSize(1<<20))
	if err != nil {
		t.Fatal(err)
	}
	client := &grpcConnection{client: msgqpb.NewMailboxServiceClient(transport), connection: transport}
	t.Cleanup(func() { _ = client.Close() })
	return mailbox, service, client
}

// 数据发送失败通过控制流结束接入，即使 Agent 尚未再次调用 Recv 也能收到取消。
func TestDownlinkFailureEndsOnlyItsSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var failed atomic.Bool
	mailbox, _, client := startDownlinkLifecycle(t, grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod == msgqpb.MailboxService_Downlink_FullMethodName {
			stream = &failedDownlinkSend{ServerStream: stream, failed: &failed}
		}
		return handler(srv, stream)
	}))
	header := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header}, nil)
	if err != nil {
		t.Fatal(err)
	}
	control := session.(*grpcMailboxSession).stream
	if _, err := mailbox.PubSession(ctx, 1, []byte("fail send")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-session.Context().Done():
	case <-ctx.Done():
		t.Fatal("数据流结束未通知接入，上行可能在线而没有下行")
	}
	if control.ctx.Err() != nil {
		t.Fatal("单个数据流失败关闭了共享控制流")
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if _, found := mailbox.lookup(1); !found {
		t.Fatal("数据流失败删除了原邮箱")
	}
	header.ConnectionID++
	restored, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	// 故障仅注入第一次数据写入；下一条数据流按原 Ack 从第一条回放。
	message, err := restored.Recv()
	if err != nil || message.Seq != 1 {
		t.Fatalf("恢复回放: %+v %v", message, err)
	}
}

type failedDownlinkSend struct {
	grpc.ServerStream
	failed *atomic.Bool
}

func (stream *failedDownlinkSend) SendMsg(message any) error {
	// 只拒绝一次发送，用下一次原 Session 恢复验证邮箱保留。
	if stream.failed.CompareAndSwap(false, true) {
		return status.Error(codes.Unavailable, "test data stream ended")
	}
	return stream.ServerStream.SendMsg(message)
}

func TestDownlinkControlClosureCancelsData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, service, client := startDownlinkLifecycle(t)
	header := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header}, nil)
	if err != nil {
		t.Fatal(err)
	}
	control := session.(*grpcMailboxSession).stream
	if err := control.client.CloseSend(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-session.Context().Done():
	case <-ctx.Done():
		t.Fatal("控制流关闭未取消数据接入")
	}
	if _, err := session.Recv(); err == nil {
		t.Fatal("控制流已关闭仍读取成功")
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	waitDownlinkRecords(t, ctx, service, client)
	if _, found := mailbox.lookup(1); !found {
		t.Fatal("控制断流删除了逻辑邮箱")
	}
	header.ConnectionID++
	restored, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
}

func waitDownlinkRecords(t testing.TB, ctx context.Context, service *mailboxService, client *grpcConnection) {
	t.Helper()
	for {
		service.attachmentsMu.Lock()
		serverCount := len(service.attachments)
		service.attachmentsMu.Unlock()
		client.mailbox.mu.Lock()
		clientCount := len(client.mailbox.sessions)
		client.mailbox.mu.Unlock()
		if serverCount == 0 && clientCount == 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("遗留接入 server=%d client=%d: %v", serverCount, clientCount, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

// 保持同一底层连接和控制流，反复使用原 SID 与新 CID；不靠销毁连接掩盖记录泄漏。
func TestDownlinkRepeatedRestoreReleasesAttachments(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	connections := &downlinkConnectionCount{}
	mailbox, service, client := startDownlinkLifecycle(t, grpc.StatsHandler(connections))
	var control *grpcMailboxStream
	for round := 0; round < 6; round++ {
		for cycle := 0; cycle < 10; cycle++ {
			cid := int64(round*10 + cycle + 1)
			for sid := int64(1); sid <= 20; sid++ {
				header := SessionHeader{RoleID: sid, SessionID: sid, ConnectionID: cid}
				session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: cid > 1, Ack: cid - 1}, nil)
				if err != nil {
					t.Fatal(err)
				}
				current := session.(*grpcMailboxSession).stream
				if control == nil {
					control = current
				}
				if control != current {
					t.Fatal("反复重连重建了控制流")
				}
				if _, err := mailbox.PubSession(ctx, sid, []byte("pending")); err != nil {
					t.Fatal(err)
				}
				if message, err := session.Recv(); err != nil || message.Seq != cid {
					t.Fatalf("下行: %+v %v", message, err)
				}
				if err := session.Close(); err != nil {
					t.Fatal(err)
				}
				// 旧 CID 不得重新绑定数据流或影响下次接入。
				old, err := client.client.Downlink(ctx, headerToProto(header))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := old.Recv(); !errors.Is(mailboxClientError(err), ErrSessionChanged) {
					t.Fatalf("旧CID仍可使用: %v", err)
				}
			}
		}
		waitDownlinkRecords(t, ctx, service, client)
		runtime.GC()
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		t.Logf("round=%d reconnects=%d heap=%d stack=%d goroutines=%d server/client attachments=0", round, (round+1)*200, memory.HeapAlloc, memory.StackInuse, runtime.NumGoroutine())
	}
	if got := connections.opened.Load(); got != 1 {
		t.Fatalf("验证期间底层连接发生重建: %d", got)
	}

}

// 只观察物理连接建立次数，避免重建 ClientConn 掩盖反复重连时的资源残留。
type downlinkConnectionCount struct{ opened atomic.Int64 }

func (*downlinkConnectionCount) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (count *downlinkConnectionCount) HandleConn(_ context.Context, event stats.ConnStats) {
	if _, ok := event.(*stats.ConnBegin); ok {
		count.opened.Add(1)
	}
}
func (*downlinkConnectionCount) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (*downlinkConnectionCount) HandleRPC(context.Context, stats.RPCStats) {}
