package msgq

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestMailboxRestoreWindowPausesWithoutDisconnecting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &testSessionStore{}, MaxBacklogMessages: 128})
	if err != nil {
		t.Fatal(err)
	}
	client := startMailboxTestGRPC(t, mailbox)
	first := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	second := SessionHeader{RoleID: 2, SessionID: 2, ConnectionID: 1}
	for _, header := range []SessionHeader{first, second} {
		if err := client.Init(ctx, InitRequest{Header: header}); err != nil {
			t.Fatal(err)
		}
	}
	for range 128 {
		if _, err := mailbox.PubSession(ctx, first.SessionID, bytes.Repeat([]byte("x"), 16<<10)); err != nil {
			t.Fatal(err)
		}
	}
	first.ConnectionID++
	restored, err := client.OpenMailboxStream(ctx, InitRequest{Header: first, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	paused := restored.(*grpcMailboxSession)
	// 保持本会话不消费，健康会话仍须可以接入和读取。
	healthy, err := client.OpenMailboxStream(ctx, InitRequest{Header: second, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer healthy.Close()
	if paused.stream != healthy.(*grpcMailboxSession).stream {
		t.Fatal("两个会话没有复用同一条 gRPC 流")
	}
	if _, err := mailbox.PubSession(ctx, second.SessionID, []byte("healthy")); err != nil {
		t.Fatal(err)
	}
	// 健康会话完成接收是暂停期间的进度屏障，不靠固定等待时间触发背压。
	if message, err := healthy.Recv(); err != nil || message.Seq != 1 || string(message.Payload) != "healthy" {
		t.Fatalf("暂停恢复消费阻塞了健康会话: message=%+v err=%v", message, err)
	}
	if cause := context.Cause(restored.Context()); cause != nil {
		t.Fatalf("恢复积压填满接收窗口后被断开: %v", cause)
	}
	for seq := int64(1); seq <= 128; seq++ {
		message, err := restored.Recv()
		if err != nil || message.Seq != seq || len(message.Payload) != 16<<10 {
			t.Fatalf("恢复下行未按序收齐: want=%d message=%+v err=%v", seq, message, err)
		}
	}
	if cause := context.Cause(restored.Context()); cause != nil {
		t.Fatalf("消费完恢复积压后会话被取消: %v", cause)
	}
	retained, found := mailbox.lookup(first.SessionID)
	if !found {
		t.Fatal("消费恢复下行后逻辑邮箱消失")
	}
	retained.mu.Lock()
	confirmed, pending := retained.downMsgs.confirmedSeq, len(retained.downMsgs.entries)
	retained.mu.Unlock()
	if confirmed != 0 || pending != 128 {
		t.Fatalf("接收窗口消费冒充了客户端 Ack: confirmed=%d pending=%d", confirmed, pending)
	}
	if err := restored.Close(); err != nil {
		t.Fatalf("恢复会话关闭失败: %v", err)
	}
	if err := healthy.Close(); err != nil {
		t.Fatalf("健康会话关闭失败: %v", err)
	}
}
