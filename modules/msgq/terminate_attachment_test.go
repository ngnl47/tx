package msgq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type blockedRestoreAdmissionStore struct {
	admissionTestStore
	entered chan struct{}
	release chan struct{}
}

func (s *blockedRestoreAdmissionStore) CompareAdmission(ctx context.Context, roleID int64, old, next AdmissionRecord) (bool, error) {
	if next.Header.ConnectionID == 2 && next.Attached {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return s.admissionTestStore.CompareAdmission(ctx, roleID, old, next)
}

func TestMailboxOldTerminateWaitsForRestoreHeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	store := &blockedRestoreAdmissionStore{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(store.release) }) }
	defer release()
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-1", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := NewLocalSessionClient(mailbox)
	request := takeoverRequest(1, 1)
	old, err := client.OpenMailboxStream(ctx, request, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	request.Restore = true
	request.Header.ConnectionID = 2
	type openResult struct {
		session MailboxStreamSession
		err     error
	}
	opened := make(chan openResult, 1)
	go func() {
		session, err := client.OpenMailboxStream(ctx, request, nil)
		opened <- openResult{session: session, err: err}
	}()
	select {
	case <-store.entered:
	case <-ctx.Done():
		t.Fatal("恢复未进入许可更新")
	}
	terminated := make(chan error, 1)
	go func() { terminated <- old.Terminate(ctx) }()
	// 恢复持有角色准入时，让旧退出进入同一队列，随后才公布新 Header。
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		mailbox.admissionMu.Lock()
		users := mailbox.admissions[request.Header.RoleID].users
		mailbox.admissionMu.Unlock()
		if users == 2 {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("旧退出未进入角色准入队列")
		}
	}
	release()
	current := <-opened
	if current.err != nil {
		t.Fatal(current.err)
	}
	defer current.session.Close()
	if err = <-terminated; !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("旧退出应拒绝新连接，实际为 %v", err)
	}
	record, err := mailbox.InspectSession(ctx, request.Header.RoleID)
	if err != nil || record.Header != request.Header || !record.Attached {
		t.Fatalf("旧退出改变了恢复后的许可: %+v, %v", record, err)
	}
	if _, err = mailbox.PubSession(ctx, request.Header.SessionID, []byte("restored")); err != nil {
		t.Fatal(err)
	}
	message, err := current.session.Recv()
	if err != nil || string(message.Payload) != "restored" {
		t.Fatalf("恢复后的下行不可用: %+v, %v", message, err)
	}
}

// 在恢复读取旧许可之后、检查本地接入之前，让旧 CID 完成正常 Close。
type closingAdmissionStore struct {
	admissionTestStore
	closeAfterRead func() error
}

func (s *closingAdmissionStore) LoadAdmission(ctx context.Context, roleID int64) (AdmissionRecord, error) {
	record, err := s.admissionTestStore.LoadAdmission(ctx, roleID)
	if err == nil && s.closeAfterRead != nil {
		closeOld := s.closeAfterRead
		s.closeAfterRead = nil
		err = closeOld()
	}
	return record, err
}

func TestMailboxRestoreAfterConcurrentDetach(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	store := &closingAdmissionStore{}
	mailbox, err := NewServer(ServerOptions{InstanceID: "gate", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := NewLocalSessionClient(mailbox)
	request := takeoverRequest(11, 1)
	old, err := client.OpenMailboxStream(ctx, request, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if _, err := mailbox.PubSession(ctx, request.Header.SessionID, []byte("pending")); err != nil {
		t.Fatal(err)
	}
	store.closeAfterRead = old.Close
	request.Header.ConnectionID++
	request.Restore = true
	current, err := client.OpenMailboxStream(ctx, request, nil)
	if err != nil {
		t.Fatalf("旧 CID 已确认解除，原 SID 恢复失败: %v", err)
	}
	defer current.Close()
	if message, err := current.Recv(); err != nil || message.Seq != 1 || string(message.Payload) != "pending" {
		t.Fatalf("未确认下行未在新 CID 回放: %+v, %v", message, err)
	}
}

func TestMailboxRestoreRejectsMissingUnconfirmedAttachment(t *testing.T) {
	ctx := t.Context()
	mailbox := admissionServer(t)
	request := takeoverRequest(11, 1)
	if err := mailbox.Init(ctx, InitRequest{Header: request.Header}); err != nil {
		t.Fatal(err)
	}
	record := AdmissionRecord{SessionID: 11, TicketOrder: 1, Header: request.Header, Ready: true, Attached: true}
	store := mailbox.store.(AdmissionStore)
	if changed, err := store.CompareAdmission(ctx, request.Header.RoleID, AdmissionRecord{}, record); err != nil || !changed {
		t.Fatalf("准备旧接入许可: %v, %v", changed, err)
	}
	client, _ := NewLocalSessionClient(mailbox)
	request.Header.ConnectionID++
	request.Restore = true
	if _, err := client.OpenMailboxStream(ctx, request, nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("权威许可仍标记旧 CID 已接入，恢复返回 %v", err)
	}
	if got, err := store.LoadAdmission(ctx, request.Header.RoleID); err != nil || got != record {
		t.Fatalf("失败恢复更改了旧接入许可: %+v, %v", got, err)
	}
}
