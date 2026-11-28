package msgq

import (
	"errors"
	"github.com/ngnl47/tx/lifecycle"
	"testing"
)

func TestReplayBudgetConcurrentCrossing(t *testing.T) {
	options := ServerOptions{InstanceID: "gate", Store: &testSessionStore{}, MaxBacklogMessages: 10, MaxTotalBacklogBytes: 128}
	s, err := NewServer(options)
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		h   SessionHeader
		err error
	}
	start, done := make(chan struct{}), make(chan outcome, 2)
	for id := int64(1); id <= 2; id++ {
		h := SessionHeader{RoleID: id, SessionID: id, ConnectionID: id}
		if err := s.Init(t.Context(), InitRequest{Header: h}); err != nil {
			t.Fatal(err)
		}
		go func() {
			<-start
			_, err := s.PubSession(t.Context(), h.SessionID, make([]byte, 80))
			done <- outcome{h, err}
		}()
	}
	close(start)
	var winners, losers int
	for range 2 {
		r := <-done
		switch {
		case r.err == nil:
			winners++
		case errors.Is(r.err, ErrDownMsgOverflow):
			losers++
			if err := s.Init(t.Context(), InitRequest{Header: r.h, Restore: true}); !errors.Is(err, ErrSessionOffline) {
				t.Fatalf("被淘汰的 SID 恢复结果 %v", err)
			}
		default:
			t.Fatal(r.err)
		}
	}
	if winners != 1 || losers != 1 {
		t.Fatalf("并发跨线接纳 %d，溢出 %d", winners, losers)
	}
	if got := s.ReplayBudgetUsed(); got != 144 {
		t.Fatalf("跨线后的计费 %d，期望 144", got)
	}
	tasks := lifecycle.NewWaitGroupContext(t.Context())
	defer tasks.Cancel()
	if err := s.Start(tasks); err != nil {
		t.Fatal(err)
	}
	tasksDone := s.tasksDone
	if err := s.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-tasksDone:
	default:
		t.Fatal("Stop 返回时后台维护仍在运行")
	}
	if got := s.ReplayBudgetUsed(); got != 0 {
		t.Fatalf("关闭后仍占 %d 字节", got)
	}
}

func TestReplayReclaimCancelledByAck(t *testing.T) {
	s, err := NewServer(ServerOptions{
		InstanceID: "gate", Store: &testSessionStore{}, MaxBacklogMessages: 1024,
		MaxBacklogBytes: 8 << 20, MaxTotalBacklogBytes: 2048, ReplayReclaimWatermark: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	a := SessionHeader{RoleID: 1, SessionID: 101, ConnectionID: 1}
	b := SessionHeader{RoleID: 2, SessionID: 303, ConnectionID: 2}
	for _, h := range []SessionHeader{a, b} {
		if err := s.Init(ctx, InitRequest{Header: h}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.PubSession(ctx, a.SessionID, make([]byte, 896)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PubSession(ctx, b.SessionID, []byte("ok")); err != nil {
		t.Fatal(err)
	}

	// 驱动与后台任务相同的两步，在已选中 A 之后插入来自 B 的真实裁剪。
	select {
	case <-s.budget.wake:
	default:
		t.Fatal("越过提前水位后没有唤醒回收")
	}
	candidate, charge := s.largestReplayBacklog()
	if candidate == nil || candidate.sessionID != a.SessionID || charge != 960 {
		t.Fatalf("未选中积压 960 字节的 A，实得 %d 字节", charge)
	}
	message, err := s.Fetch(ctx, FetchRequest{Header: b})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Confirm(ctx, ConfirmRequest{Header: b, Ack: message.Seq}); err != nil {
		t.Fatal(err)
	}
	s.reclaimReplayBacklog(ctx, candidate, charge)
	if got := s.ReplayBudgetUsed(); got != 960 {
		t.Fatalf("Ack 后应保留 A 的 960 字节，实得 %d", got)
	}
	for _, h := range []SessionHeader{a, b} {
		published, err := s.PubSession(ctx, h.SessionID, []byte("next"))
		if err != nil || published.Seq != 2 {
			t.Fatalf("原 SID %d 后续消息应为序号 2，实际为 %+v，错误 %v", h.SessionID, published, err)
		}
	}
}

func TestReplayEvictionReleasesAdmissionAndIsolatesLateLogout(t *testing.T) {
	ctx := t.Context()
	store := &admissionTestStore{}
	makeGate := func(id string) (*Server, SessionClient) {
		t.Helper()
		s, err := NewServer(ServerOptions{Store: store, InstanceID: id, MaxBacklogMessages: 10, MaxTotalBacklogBytes: 64})
		if err != nil {
			t.Fatal(err)
		}
		c, err := NewLocalSessionClient(s)
		if err != nil {
			t.Fatal(err)
		}
		return s, c
	}
	a, oldClient := makeGate("gate-a")
	b, newClient := makeGate("gate-b")
	request := takeoverRequest(11, 1)
	old, err := oldClient.OpenMailboxStream(ctx, request, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if _, err := a.PubSession(ctx, 11, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.PubSession(ctx, 11, []byte("!")); !errors.Is(err, ErrDownMsgOverflow) {
		t.Fatalf("溢出结果 %v", err)
	}
	record, err := a.InspectSession(ctx, 47)
	if err != nil || record.SessionID != 0 || record.Attached || record.Ready || record.TicketOrder != 1 {
		t.Fatalf("淘汰完成后的旧许可 %+v，错误 %v", record, err)
	}
	request.Restore = true
	request.Header.ConnectionID++
	if _, err := oldClient.OpenMailboxStream(ctx, request, nil); err == nil {
		t.Fatal("已退休 SID 恢复成功")
	}
	if _, found, err := store.FindRole(ctx, 47); err != nil || found {
		t.Fatalf("旧 SID 尝试恢复后重新占用了空角色，found=%v err=%v", found, err)
	}
	next := takeoverRequest(22, 2)
	next.Admission.Policy = RejectExisting
	fresh, err := newClient.OpenMailboxStream(ctx, next, nil)
	if err != nil {
		t.Fatalf("另一 Gate 接受新票失败 %v", err)
	}
	defer fresh.Close()
	if err := b.TerminateLogicalSession(ctx, 47, 11); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PubSession(ctx, 22, []byte("new")); err != nil {
		t.Fatalf("旧 SID 迟到退出影响新 SID: %v", err)
	}
}
