package msgq

import (
	"context"
	"errors"
	"testing"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
)

// 只暂停客户端真正的 ACK Send；接入、下行、裁剪与关闭仍走回环 gRPC。
type ackWrite struct {
	request *msgqpb.MailboxStreamRequest
	allow   chan struct{}
}

type ackGate chan ackWrite

func (gate ackGate) intercept(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, start grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
	stream, err := start(ctx, desc, conn, method, options...)
	if err != nil || method != msgqpb.MailboxService_MailboxStream_FullMethodName {
		return stream, err
	}
	return &gatedAckStream{ClientStream: stream, gate: gate}, nil
}

type gatedAckStream struct {
	grpc.ClientStream
	gate ackGate
}

func (s *gatedAckStream) SendMsg(message any) error {
	r := message.(*msgqpb.MailboxStreamRequest)
	if r.Kind == msgqpb.MailboxStreamRequest_KIND_ACK {
		w := ackWrite{r, make(chan struct{})}
		select {
		case s.gate <- w:
		case <-s.Context().Done():
			return s.Context().Err()
		}
		select {
		case <-w.allow:
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
	return s.ClientStream.SendMsg(message)
}

func (gate ackGate) expect(t *testing.T, header SessionHeader, ack int64) chan struct{} {
	t.Helper()
	select {
	case w := <-gate:
		if headerFromProto(w.request.Header) != header || w.request.Ack != ack {
			t.Fatalf("实际写流 = %v，期望 %v Ack=%d", w.request, header, ack)
		}
		return w.allow
	case <-time.After(3 * time.Second):
		t.Fatalf("没有写出 %v Ack=%d", header, ack)
		return nil
	}
}

// 观察服务端有效裁剪和活动时间，不能以本地 Ack 返回代替。
func waitMailboxAck(t *testing.T, mailbox *Server, sid, seq int64, after time.Time) {
	t.Helper()
	session, found := mailbox.lookup(sid)
	if !found {
		t.Fatalf("邮箱不存在: %d", sid)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		session.mu.Lock()
		confirmed, activity := session.downMsgs.confirmedSeq, session.lastActivity
		session.mu.Unlock()
		if confirmed == seq && activity.After(after) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 MsgQ 裁剪或活动更新超时: sid=%d confirmed=%d want=%d", sid, confirmed, seq)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestMailboxAckCoalescesInFlightAndRetainsCapacityAndKeepalive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &testSessionStore{}, MaxBacklogMessages: 4, MaxBacklogBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	gate := make(ackGate)
	client := startMailboxTestGRPC(t, mailbox, grpc.WithStreamInterceptor(gate.intercept))
	a := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	b := SessionHeader{RoleID: 2, SessionID: 2, ConnectionID: 2}
	first, err := client.OpenMailboxStream(ctx, InitRequest{Header: a}, nil)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := client.OpenMailboxStream(ctx, InitRequest{Header: b}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for seq := int64(1); seq <= 4; seq++ {
		if _, err = mailbox.PubSession(ctx, a.SessionID, []byte("xx")); err != nil {
			t.Fatal(err)
		}
		if msg, err := first.Recv(); err != nil || msg.Seq != seq {
			t.Fatalf("接收 %d: %v %v", seq, msg, err)
		}
	}
	if err = first.Ack(ctx, 1); err != nil {
		t.Fatal(err)
	}
	release := gate.expect(t, a, 1)
	for _, ack := range []int64{2, 3, 4} {
		if err = first.Ack(ctx, ack); err != nil {
			t.Fatal(err)
		}
	}
	if err = peer.Ack(ctx, 0); err != nil {
		t.Fatal(err)
	}
	close(release)
	release = gate.expect(t, a, 4)
	// 同一接入再次登记时必须排在已经待发的其他接入之后。
	if err = first.Ack(ctx, 4); err != nil {
		t.Fatal(err)
	}
	close(release)
	close(gate.expect(t, b, 0))
	release = gate.expect(t, a, 4)
	waitMailboxAck(t, mailbox, a.SessionID, 4, time.Time{})
	// 当前已有全部 4 条 / 8 字节的可用空间，第五条溢出的契约另有用例。
	for range 4 {
		if _, err = mailbox.PubSession(ctx, a.SessionID, []byte("yy")); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	// CLOSED 回执也表明同流中前一条 peer Ack 已在 MsgQ 处理。
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	// 即使从未消费下行，同值 0 仍能刷新活动时间。
	session, _ := mailbox.lookup(b.SessionID)
	session.mu.Lock()
	activity := session.lastActivity
	session.mu.Unlock()
	if err = peer.Ack(ctx, 0); err != nil {
		t.Fatal(err)
	}
	close(gate.expect(t, b, 0))
	waitMailboxAck(t, mailbox, b.SessionID, 0, activity)
	if err = peer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMailboxAckRestoreReplaysClientWatermark(t *testing.T) {
	for _, broken := range []bool{false, true} {
		name := "revoke"
		if broken {
			name = "lost-control-stream"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			mailbox := admissionServer(t)
			gate := make(ackGate)
			oldClient := startMailboxTestGRPC(t, mailbox, grpc.WithStreamInterceptor(gate.intercept))
			newClient := startMailboxTestGRPC(t, mailbox)
			init := takeoverRequest(50, 1)
			oldHeader := init.Header
			revoked := make(chan struct{})
			old, err := oldClient.OpenMailboxStream(ctx, init, func() { close(revoked) })
			if err != nil {
				t.Fatal(err)
			}
			for seq := int64(1); seq <= 3; seq++ {
				if _, err = mailbox.PubSession(ctx, oldHeader.SessionID, []byte("data")); err != nil {
					t.Fatal(err)
				}
				if msg, err := old.Recv(); err != nil || msg.Seq != seq {
					t.Fatalf("旧接入下行 %d: %v %v", seq, msg, err)
				}
			}
			if err = old.Ack(ctx, 0); err != nil {
				t.Fatal(err)
			}
			release := gate.expect(t, oldHeader, 0)
			if err = old.Ack(ctx, 2); err != nil {
				t.Fatal(err)
			}
			init.Restore = true
			init.Ack = 2
			init.Header.ConnectionID++
			var current MailboxStreamSession
			if broken {
				// 丢失原控制流时，旧句柄只能重开控制流完成解除确认，不能把待发 Ack 带过去。
				stream := old.(*grpcMailboxSession).stream
				stream.cancel()
				waitMailboxSignal(t, stream.done)
				if err = old.Close(); err != nil {
					t.Fatal(err)
				}
				current, err = newClient.OpenMailboxStream(ctx, init, nil)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				restored := make(chan MailboxStreamSession, 1)
				failure := make(chan error, 1)
				go func() {
					s, err := newClient.OpenMailboxStream(ctx, init, nil)
					if err != nil {
						failure <- err
						return
					}
					restored <- s
				}()
				select {
				case <-revoked:
				case err := <-failure:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err = old.Ack(ctx, 3); !errors.Is(err, ErrSessionChanged) {
					t.Fatalf("撤销后仍可登记 Ack: %v", err)
				}
				close(release)

				select {
				case current = <-restored:
				case w := <-gate:
					t.Fatalf("旧 CID 待发 Ack 泄漏到新接入: %v", w.request)
				case err := <-failure:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}

			}
			if msg, err := current.Recv(); err != nil || msg.Seq != 3 {
				t.Fatalf("期望只回放 3: %v %v", msg, err)
			}
			if err = mailbox.Confirm(ctx, ConfirmRequest{Header: oldHeader, Ack: 3}); !errors.Is(err, ErrSessionChanged) {
				t.Fatalf("MsgQ 接受迟到旧 CID: %v", err)
			}
			waitMailboxAck(t, mailbox, oldHeader.SessionID, 2, time.Time{})
			if err = current.Close(); err != nil {
				t.Fatal(err)
			}
			if err = old.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 正常断开时应用 ctx 可以已取消；CLOSED 必须覆盖本次接入最后排队的 Ack。
func TestMailboxCloseFlushesOwnAckBeforeConfirmation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mailbox := admissionServer(t)
	gate := make(ackGate)
	client := startMailboxTestGRPC(t, mailbox, grpc.WithStreamInterceptor(gate.intercept))
	peerHeader := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	header := SessionHeader{RoleID: 2, SessionID: 2, ConnectionID: 2}
	peer, err := client.OpenMailboxStream(ctx, InitRequest{Header: peerHeader}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ingress, disconnect := context.WithCancel(ctx)
	defer disconnect()
	s, err := client.OpenMailboxStream(ingress, InitRequest{Header: header}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = mailbox.PubSession(ctx, header.SessionID, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if msg, err := s.Recv(); err != nil || msg.Seq != 1 {
		t.Fatalf("下行: %v %v", msg, err)
	}
	if err = peer.Ack(ctx, 0); err != nil {
		t.Fatal(err)
	}
	release := gate.expect(t, peerHeader, 0)
	if err = peer.Ack(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err = s.Ack(ctx, 1); err != nil {
		t.Fatal(err)
	}
	disconnect()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	// 让 CLOSE 和两个待发句柄同时可用，避免依赖调度先后或用固定 sleep 排序。
	for len(s.(*grpcMailboxSession).stream.requests) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	close(release)
	close(gate.expect(t, header, 1))
	if err = waitMailboxResult(t, closed); err != nil {
		t.Fatal(err)
	}
	session, _ := mailbox.lookup(header.SessionID)
	session.mu.Lock()
	confirmed := session.downMsgs.confirmedSeq
	session.mu.Unlock()
	if confirmed != 1 {
		t.Fatalf("CLOSED 先于最终裁剪: Ack=%d", confirmed)
	}
	close(gate.expect(t, peerHeader, 0))
	if err = peer.Close(); err != nil {
		t.Fatal(err)
	}
}
