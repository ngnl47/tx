package msgq

import (
	"context"
	"testing"
	"time"
)

func TestLocalSessionHeadersAndExpiredSubscription(t *testing.T) {
	ctx := context.Background()
	server, err := NewServer(ServerOptions{InstanceID: "gate", Store: &testSessionStore{}, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	h := SessionHeader{RoleID: 1, SessionID: 101, ConnectionID: 7}
	if err := server.Init(ctx, InitRequest{Header: h}); err != nil {
		t.Fatal(err)
	}
	if err := server.JoinTopics(ctx, TopicRequest{Header: h, Topics: []string{"news"}}); err != nil {
		t.Fatal(err)
	}
	headers := server.LocalSessionHeaders()
	if len(headers) != 1 || headers[0] != h {
		t.Fatalf("headers=%v", headers)
	}
	headers[0].SessionID = 202
	if got := server.LocalSessionHeaders(); len(got) != 1 || got[0] != h {
		t.Fatal("调用者修改了内部身份")
	}
	if removed, err := server.TerminateDeadSessions(ctx, time.Now().Add(4*time.Minute)); removed != 1 || err != nil {
		t.Fatalf("expire=%d/%v", removed, err)
	}
	if got := server.LocalSessionHeaders(); len(got) != 0 {
		t.Fatalf("已过期 SID 仍参与快照: %v", got)
	}
	result, err := server.BroadcastTopic(ctx, BroadcastTopicRequest{Topic: "news", Payload: []byte("after")})
	if err != nil || result.Attempted != 0 {
		t.Fatalf("过期后订阅未清理: %+v/%v", result, err)
	}
}
