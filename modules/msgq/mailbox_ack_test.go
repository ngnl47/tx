package msgq

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMailboxAckRestoreReplaysClientWatermark(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mailbox := admissionServer(t)
	client, err := NewLocalSessionClient(mailbox)
	if err != nil {
		t.Fatal(err)
	}
	request := takeoverRequest(50, 1)
	old, err := client.OpenMailboxStream(ctx, request, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	for seq := int64(1); seq <= 3; seq++ {
		if _, err := mailbox.PubSession(ctx, request.Header.SessionID, []byte("data")); err != nil {
			t.Fatal(err)
		}
		if msg, err := old.Recv(); err != nil || msg.Seq != seq {
			t.Fatalf("旧接入下行 %d: %v %v", seq, msg, err)
		}
	}
	if err := old.Ack(ctx, 1); err != nil {
		t.Fatal(err)
	}
	request.Restore = true
	request.Header.ConnectionID++
	request.Ack = 2
	current, err := client.OpenMailboxStream(ctx, request, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if err := old.Ack(ctx, 3); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("迟到的旧 Ack 返回 %v", err)
	}
	if msg, err := current.Recv(); err != nil || msg.Seq != 3 {
		t.Fatalf("新接入回放 %v, %v", msg, err)
	}
	_, retained, _ := mailbox.BacklogSnapshot()
	if retained != 1 {
		t.Fatalf("恢复后仍未确认的消息数 %d，期望 1", retained)
	}
}
