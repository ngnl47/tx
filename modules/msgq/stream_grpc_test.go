package msgq

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/discovery"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestMailboxStreamMultiplexesSessionsAndKeepsAckIsolated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &testSessionStore{}, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	if err := RegisterMailboxService(server, mailbox); err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	transport, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := msgqpb.NewMailboxServiceClient(transport)
	first := SessionHeader{RoleID: 47, SessionID: 11, ConnectionID: 1}
	second := SessionHeader{RoleID: 48, SessionID: 12, ConnectionID: 1}
	for _, header := range []SessionHeader{first, second} {
		if err := mailbox.Init(ctx, InitRequest{Header: header}); err != nil {
			t.Fatal(err)
		}
	}
	streamCtx, stopStream := context.WithCancel(ctx)
	stream, err := client.MailboxStream(streamCtx)
	if err != nil {
		t.Fatal(err)
	}
	for _, header := range []SessionHeader{first, second} {
		if err := stream.Send(&msgqpb.MailboxStreamRequest{Header: headerToProto(header), Kind: msgqpb.MailboxStreamRequest_KIND_OPEN, Init: initToProto(InitRequest{Header: header, Restore: true})}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		response, err := stream.Recv()
		if err != nil || response.GetKind() != msgqpb.MailboxStreamResponse_KIND_OPENED || response.GetErrorMessage() != "" {
			t.Fatalf("open: %+v %v", response, err)
		}
	}
	if _, err := mailbox.PubSession(ctx, first.SessionID, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := mailbox.PubSession(ctx, first.SessionID, []byte("one-more")); err != nil {
		t.Fatal(err)
	}
	if _, err := mailbox.PubSession(ctx, second.SessionID, []byte("two")); err != nil {
		t.Fatal(err)
	}
	seen := make(map[int64][]string)
	for _, header := range []SessionHeader{first, second} {
		data, err := client.Downlink(ctx, headerToProto(header))
		if err != nil {
			t.Fatal(err)
		}
		count := 1
		if header == first {
			count = 2
		}
		for len(seen[header.SessionID]) < count {
			batch, err := data.Recv()
			if err != nil {
				t.Fatal(err)
			}
			for _, message := range batch.Messages {
				seen[header.SessionID] = append(seen[header.SessionID], string(message.GetPayload()))
			}
		}
	}
	if len(seen[first.SessionID]) != 2 || seen[first.SessionID][0] != "one" || seen[first.SessionID][1] != "one-more" || len(seen[second.SessionID]) != 1 || seen[second.SessionID][0] != "two" {
		t.Fatalf("shared stream mixed Sessions: %v", seen)
	}
	if err := stream.Send(&msgqpb.MailboxStreamRequest{Header: headerToProto(first), Kind: msgqpb.MailboxStreamRequest_KIND_ACK, Ack: 1}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		session, found := mailbox.lookup(first.SessionID)
		if found {
			session.mu.Lock()
			confirmed := session.downMsgs.confirmedSeq
			session.mu.Unlock()
			if confirmed == 1 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("第一会话 Ack 未由共享流处理")
		}
		time.Sleep(time.Millisecond)
	}
	defer stopStream()
	oldFirst := first
	first.ConnectionID = 2
	second.ConnectionID = 2
	if err := mailbox.Init(ctx, InitRequest{Header: first, Restore: true, Ack: 1}); err != nil {
		t.Fatal(err)
	}
	if err := mailbox.Init(ctx, InitRequest{Header: second, Restore: true, Ack: 0}); err != nil {
		t.Fatal(err)
	}
	// 接管后旧连接不能推进游标、裁剪下行或终止新连接。
	if err := mailbox.Confirm(ctx, ConfirmRequest{Header: oldFirst, Ack: 2}); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("旧连接 Confirm: %v", err)
	}
	if err := mailbox.TerminateSession(ctx, oldFirst); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("旧连接 Terminate: %v", err)
	}
	retired := make(map[int64]bool)
	for range 2 {
		response, err := stream.Recv()
		if err != nil || response.GetErrorMessage() == "" || response.GetHeader().GetConnectionId() != 1 {
			t.Fatalf("旧订阅应收到接管错误: %+v, %v", response, err)
		}
		retired[response.GetHeader().GetSessionId()] = true
	}
	if !retired[first.SessionID] || !retired[second.SessionID] {
		t.Fatalf("未隔离全部旧订阅: %v", retired)
	}
	firstPending, err := mailbox.FetchSome(ctx, FetchSomeRequest{Header: first, Max: 1})
	if err != nil || len(firstPending.Messages) != 1 || firstPending.Messages[0].Seq != 2 {
		t.Fatalf("第一会话确认后待恢复消息 = %+v, %v", firstPending, err)
	}
	secondPending, err := mailbox.FetchSome(ctx, FetchSomeRequest{Header: second, Max: 1})
	if err != nil || len(secondPending.Messages) != 1 || secondPending.Messages[0].Seq != 1 {
		t.Fatalf("第二会话未确认消息 = %+v, %v", secondPending, err)
	}
}

func TestPublishStreamProcessesSessionAndRoleMessagesInOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := &testSessionStore{}
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: store, MaxBacklogMessages: 8})
	if err != nil {
		t.Fatal(err)
	}
	header := SessionHeader{RoleID: 47, SessionID: 10, ConnectionID: 1}
	if err := mailbox.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	peer := SessionHeader{RoleID: 47, SessionID: 13, ConnectionID: 2}
	if err := mailbox.Init(ctx, InitRequest{Header: peer}); err != nil {
		t.Fatal(err)
	}
	binding, found, err := store.FindRole(ctx, header.RoleID)
	if err != nil || !found {
		t.Fatalf("FindRole = %+v, %v, found=%v", binding, err, found)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	if err := RegisterMailboxService(server, mailbox); err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	transport, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	// 奇数角色搭配偶数 SID；按 SID 选流会破坏混发契约。
	c := &grpcConnection{connection: transport, client: msgqpb.NewMailboxServiceClient(transport)}
	sender, routes, _ := newSenderForTest(t, c, SessionBinding{RoleID: header.RoleID, SessionID: header.SessionID, ConnectionID: 1, InstanceID: binding.InstanceID})
	if _, err := routes.ClaimRole(ctx, binding); err != nil {
		t.Fatal(err)
	}
	if err := sender.SendSession(ctx, header.SessionID, []byte("Notify")); err != nil {
		t.Fatal(err)
	}
	if err := sender.SendRole(ctx, header.RoleID, []byte("Pong")); err != nil {
		t.Fatal(err)
	}
	if err := sender.SendSession(ctx, header.SessionID, []byte("Notify2")); err != nil {
		t.Fatal(err)
	}
	if len(routes.findSessionIDs) != 1 {
		t.Fatal("同角色混发应复用一路且只冷查一次 SID")
	}
	other := SessionHeader{RoleID: 48, SessionID: 15, ConnectionID: 3}
	if err := mailbox.Init(ctx, InitRequest{Header: other}); err != nil {
		t.Fatal(err)
	}
	routes.binding = SessionBinding{RoleID: other.RoleID, SessionID: other.SessionID, ConnectionID: other.ConnectionID, InstanceID: binding.InstanceID}
	if err := sender.SendSession(ctx, other.SessionID, []byte("独立角色")); err != nil {
		t.Fatal(err)
	}
	var pending FetchSomeResult
	for len(pending.Messages) < 3 {
		msg, err := mailbox.Fetch(ctx, FetchRequest{Header: header})
		if err != nil {
			t.Fatal(err)
		}
		pending.Messages = append(pending.Messages, msg)
	}
	for index, want := range []string{"Notify", "Pong", "Notify2"} {
		if got := string(pending.Messages[index].Payload); got != want {
			t.Fatalf("message[%d] = %q, want %q", index, got, want)
		}
	}
	peerPending, err := mailbox.FetchSome(ctx, FetchSomeRequest{Header: peer, Max: 1})
	if err != nil || len(peerPending.Messages) != 1 || string(peerPending.Messages[0].Payload) != "Pong" {
		t.Fatalf("角色消息没有扇出到同角色的第二邮箱: %+v, %v", peerPending, err)
	}
}

func TestPublishStreamRoleRejectionOnlyInvalidatesOldBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := &testSessionStore{}
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: store, MaxBacklogMessages: 8})
	if err != nil {
		t.Fatal(err)
	}
	first := SessionHeader{RoleID: 47, SessionID: 11, ConnectionID: 1}
	if err := mailbox.Init(ctx, InitRequest{Header: first}); err != nil {
		t.Fatal(err)
	}
	oldBinding, found, err := store.FindRole(ctx, first.RoleID)
	if err != nil || !found {
		t.Fatalf("old role binding = %+v, found=%v, err=%v", oldBinding, found, err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	if err := RegisterMailboxService(server, mailbox); err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	directory := discovery.NewServiceDirectory()
	if err := directory.Replace([]discovery.Instance{{
		ID: "msgq-a", Endpoint: listener.Addr().String(), Services: []string{"msgq"}, Status: discovery.StatusRunning,
	}}); err != nil {
		t.Fatal(err)
	}
	sessions, err := NewSessionRouter("msgq", directory, store, 8)
	if err != nil {
		t.Fatal(err)
	}
	roles, err := NewRoleRouter("msgq", directory, store.FindRole, 8)
	if err != nil {
		t.Fatal(err)
	}
	dialer, err := NewGRPCDialer(insecure.NewCredentials())
	if err != nil {
		t.Fatal(err)
	}
	sender, err := NewSender(sessions, roles, dialer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	if err := sender.SendRole(ctx, first.RoleID, []byte("warm")); err != nil {
		t.Fatal(err)
	}
	for {
		pending, err := mailbox.FetchSome(ctx, FetchSomeRequest{Header: first, Max: 1})
		if err == nil && len(pending.Messages) == 1 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("等待首条异步角色消息: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	if err := mailbox.TerminateSession(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := mailbox.maintainRole(ctx, first.RoleID, time.Now()); err != nil {
		t.Fatal(err)
	}
	second := SessionHeader{RoleID: first.RoleID, SessionID: 12, ConnectionID: 2}
	if err := mailbox.Init(ctx, InitRequest{Header: second}); err != nil {
		t.Fatal(err)
	}
	newBinding, found, err := store.FindRole(ctx, second.RoleID)
	if err != nil || !found || newBinding == oldBinding {
		t.Fatalf("new role binding = %+v, found=%v, err=%v", newBinding, found, err)
	}

	if err := sender.SendRole(ctx, second.RoleID, []byte("stale")); err != nil {
		t.Fatal(err)
	}
	for {
		if _, found := roles.cache.GetIfPresent(second.RoleID); !found {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("旧角色归属未失效")
		}
		time.Sleep(time.Millisecond)
	}
	if err := sender.SendRole(ctx, second.RoleID, []byte("next")); err != nil {
		t.Fatal(err)
	}
	for {
		pending, err := mailbox.FetchSome(ctx, FetchSomeRequest{Header: second, Max: 2})
		if err == nil && len(pending.Messages) == 1 && pending.Messages[0].Seq == 1 && string(pending.Messages[0].Payload) == "next" {
			break
		}
		if err == nil && len(pending.Messages) != 0 {
			t.Fatalf("new session mailbox = %+v; want next", pending)
		}
		if ctx.Err() != nil {
			t.Fatalf("等待新的异步角色消息: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}

// 历史断流只记录日志，不阻断最终关闭；后续发布可新建流，但不重投旧消息。
func TestPublishStreamHistoricalDisconnectDoesNotBlockClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &testSessionStore{}, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	header := SessionHeader{RoleID: 47, SessionID: 11, ConnectionID: 1}
	if err := mailbox.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	if err := RegisterMailboxService(server, mailbox); err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	transport, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	connection := &grpcConnection{client: msgqpb.NewMailboxServiceClient(transport)}
	if err := connection.SendSession(ctx, header.SessionID, header.RoleID, []byte("before")); err != nil {
		t.Fatal(err)
	}
	if _, err := mailbox.Fetch(ctx, FetchRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	previous := connection.publisher.stream
	server.Stop()
	select {
	case <-previous.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !errors.Is(previous.closeErr, ErrRouteUnavailable) {
		t.Fatalf("未记录历史断流: %v", previous.closeErr)
	}
	for range 2 {
		if err := previous.Close(); err != nil {
			t.Fatalf("历史断流不能阻断关闭: %v", err)
		}
	}
	// 同址恢复服务，模拟底层连接重建；真实实例身份轮换由连接缓存另外覆盖。
	listener, err = net.Listen("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	replacement := grpc.NewServer()
	if err := RegisterMailboxService(replacement, mailbox); err != nil {
		t.Fatal(err)
	}
	go func() { _ = replacement.Serve(listener) }()
	defer replacement.Stop()
	transport.ResetConnectBackoff()
	if err := connection.SendSession(ctx, header.SessionID, header.RoleID, []byte("after")); err != nil {
		t.Fatal(err)
	}
	if connection.publisher.stream == previous {
		t.Fatal("新发布仍复用已断开的流")
	}
	msg, err := mailbox.Fetch(ctx, FetchRequest{Header: header})
	if err != nil || string(msg.Payload) != "after" {
		t.Fatalf("新流投递结果：%v, %v", msg, err)
	}
	if err := connection.publisher.stream.Close(); err != nil {
		t.Fatal(err)
	}
}
