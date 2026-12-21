package msgq

import (
	"context"
	"errors"
	"testing"
)

type stopSessionStore struct {
	admissionTestStore
	unbindErr error
	replace   AdmissionRecord
}

func (s *stopSessionStore) CompareAdmission(ctx context.Context, id int64, old, next AdmissionRecord) (bool, error) {
	// 在旧实例完成读取后，模拟新一代已经接管该角色。
	if next.SessionID == 0 && s.replace.SessionID != 0 {
		if _, err := s.admissionTestStore.CompareAdmission(ctx, id, old, s.replace); err != nil {
			return false, err
		}
	}
	return s.admissionTestStore.CompareAdmission(ctx, id, old, next)
}

func (s *stopSessionStore) Unbind(ctx context.Context, binding SessionBinding) (bool, error) {
	if s.unbindErr != nil {
		return false, s.unbindErr
	}
	return s.testSessionStore.Unbind(ctx, binding)
}

func detachedMailbox(t *testing.T, store *stopSessionStore, request InitRequest) *Server {
	t.Helper()
	s, err := NewServer(ServerOptions{InstanceID: "old", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewLocalSessionClient(s)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.OpenMailboxStream(t.Context(), request, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStopRetiresSIDBeforeReleasingRole(t *testing.T) {
	ctx := t.Context()
	store := &stopSessionStore{unbindErr: errors.New("SID 解绑未确认")}
	request := takeoverRequest(11, 5)
	s := detachedMailbox(t, store, request)
	if err := s.Stop(ctx); !errors.Is(err, store.unbindErr) {
		t.Fatalf("未确认 SID 解绑就完成退役: %v", err)
	}
	if _, found, err := store.FindRole(ctx, 47); err != nil || !found || s.SessionCount() != 1 {
		t.Fatalf("丢失待重试的归属或邮箱: found=%t count=%d err=%v", found, s.SessionCount(), err)
	}
	store.unbindErr = nil
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	record, err := store.LoadAdmission(ctx, 47)
	if err != nil || record != (AdmissionRecord{TicketOrder: 5, ExpiresAt: request.Admission.ExpiresAt}) {
		t.Fatalf("退役后仅应保留票据水位: %+v err=%v", record, err)
	}
	if _, found, err := store.FindRole(ctx, 47); err != nil || found || s.SessionCount() != 0 {
		t.Fatalf("重试未完成退役: found=%t count=%d err=%v", found, s.SessionCount(), err)
	}
}

func TestStopKeepsNewGateAdmissionOnRetry(t *testing.T) {
	ctx := t.Context()
	store := &stopSessionStore{}
	s := detachedMailbox(t, store, takeoverRequest(11, 5))
	store.replace = AdmissionRecord{SessionID: 12, TicketOrder: 6, Ready: true, Attached: true, Header: takeoverRequest(12, 6).Header}
	if err := s.Stop(ctx); !errors.Is(err, ErrSessionAdmission) {
		t.Fatalf("许可切换时未报告冲突: %v", err)
	}
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if record, err := store.LoadAdmission(ctx, 47); err != nil || record != store.replace {
		t.Fatalf("迟到的清理覆盖了新一代许可: %+v err=%v", record, err)
	}
}

func TestStopReleasesRoleAndRejectsReinitialization(t *testing.T) {
	ctx := context.Background()
	store := &testSessionStore{}
	old, err := NewServer(ServerOptions{InstanceID: "old", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	header := SessionHeader{RoleID: 47, SessionID: 11, ConnectionID: 1}
	if err := old.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatal(err)
	}
	if err := old.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := old.Init(ctx, InitRequest{Header: header}); err == nil {
		t.Fatal("stopped mailbox accepted Init")
	}
	next, err := NewServer(ServerOptions{InstanceID: "next", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	header.SessionID = 12
	if err := next.Init(ctx, InitRequest{Header: header}); err != nil {
		t.Fatalf("role remained bound after Stop: %v", err)
	}
	if err := old.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := next.Touch(ctx, TouchRequest{Header: header}); err != nil {
		t.Fatalf("repeated Stop affected new owner: %v", err)
	}
}
