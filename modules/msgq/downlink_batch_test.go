package msgq

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

// 合批不能将原来可发送的大消息拼成超过 gRPC 默认接收上限的一包。
func TestRemoteDownlinkBatchKeepsLargeMessagesSeparate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-batch", Store: &testSessionStore{}, MaxBacklogMessages: 1024, MaxBacklogBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	client := startMailboxTestGRPC(t, mailbox)
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	if err := client.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 1<<20)
	for range 5 {
		if _, err := mailbox.PubSession(ctx, header.SessionID, payload); err != nil {
			t.Fatal(err)
		}
	}
	session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	for seq := int64(1); seq <= 5; seq++ {
		message, err := session.Recv()
		if err != nil || message.Seq != seq || !bytes.Equal(message.Payload, payload) {
			t.Fatalf("大消息 %d: seq=%d bytes=%d err=%v", seq, message.Seq, len(message.Payload), err)
		}
	}
}

// 真实远端流必须保留已经到达消息的合写能力；不预读下一包，也不依靠客户端 Ack 释放传输批次。
func TestRemoteDownlinkBatchKeepsReplayAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-batch", Store: &testSessionStore{}, MaxBacklogMessages: 1024, MaxBacklogBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	client := startMailboxTestGRPC(t, mailbox)
	header := SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	if err := client.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	for range 7 {
		if _, err := mailbox.PubSession(ctx, header.SessionID, []byte("down")); err != nil {
			t.Fatal(err)
		}
	}
	session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	available, ok := session.(interface {
		TryRecv() (FetchResult, bool, error)
	})
	if !ok {
		t.Fatal("远端下行不支持消费当前传输包，Agent TCP 合写分支失效")
	}
	if _, ready, err := available.TryRecv(); ready || err != nil {
		t.Fatalf("TryRecv 不应读取网络: %v %v", ready, err)
	}
	first, err := session.Recv()
	if err != nil || first.Seq != 1 {
		t.Fatalf("首条: %v %v", first, err)
	}
	for seq := int64(2); seq <= 5; seq++ {
		message, ready, err := available.TryRecv()
		if err != nil || !ready || message.Seq != seq {
			t.Fatalf("批内顺序 %d: %v %v %v", seq, message, ready, err)
		}
	}
	if _, ready, err := available.TryRecv(); ready || err != nil {
		t.Fatalf("耗尽后不应预取下一包: %v %v", ready, err)
	}
	if message, err := session.Recv(); err != nil || message.Seq != 6 {
		t.Fatalf("下一包: %v %v", message, err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ready, err := available.TryRecv(); ready || !errors.Is(err, context.Canceled) {
		t.Fatalf("关闭后返回了批内旧消息: %v %v", ready, err)
	}
	header.ConnectionID++
	restored, err := client.OpenMailboxStream(ctx, InitRequest{Header: header, Restore: true, Ack: 3}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	for seq := int64(4); seq <= 7; seq++ {
		message, err := restored.Recv()
		if err != nil || message.Seq != seq {
			t.Fatalf("重连未按 Ack 回放 %d: %v %v", seq, message, err)
		}
	}
}
