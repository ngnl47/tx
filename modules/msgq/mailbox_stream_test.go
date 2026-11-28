package msgq

import (
	"context"
	"errors"
	"testing"
	"time"
)

type expiringFetchStore struct{ testSessionStore }

func (*expiringFetchStore) leaseRefreshInterval() time.Duration { return time.Nanosecond }
func (*expiringFetchStore) Refresh(context.Context, SessionBinding) (bool, error) {
	return false, nil
}

func TestMailboxSessionEndsWhenFetchLosesLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: &expiringFetchStore{}, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewLocalSessionClient(mailbox)
	if err != nil {
		t.Fatal(err)
	}
	header := SessionHeader{RoleID: 1, SessionID: 1, ConnectionID: 1}
	session, err := client.OpenMailboxStream(ctx, InitRequest{Header: header}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.Recv(); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("租约失效后读取返回 %v", err)
	}
	if cause := context.Cause(session.Context()); !errors.Is(cause, ErrSessionChanged) {
		t.Fatalf("读取失败后接入状态 %v", cause)
	}
}
