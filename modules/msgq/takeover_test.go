package msgq

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"github.com/ngnl47/tx/modules/rpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func takeoverRequest(sid, order int64) InitRequest {
	return InitRequest{Header: SessionHeader{RoleID: 47, SessionID: sid, ConnectionID: sid}, Admission: &SessionAdmission{Policy: ReplaceExisting, TicketOrder: order, ExpiresAt: time.Now().Add(time.Minute)}}
}

func TestSessionTakeoverDebugEvidence(t *testing.T) {
	for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo} {
		t.Run(level.String(), func(t *testing.T) {
			var output bytes.Buffer
			txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: level})))
			t.Cleanup(func() { txlog.SetDefault(nil) })

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			box := admissionServer(t)
			local, err := NewLocalSessionClient(box)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := local.OpenMailboxStream(ctx, takeoverRequest(11, 1), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			router := testControlRouter(t, box)
			// 两次 RPC 都能成功，只有第二次真正撤销了当前许可。
			sessions := []int64{10, 11}
			for _, sid := range sessions {
				if err := router.TerminateLogicalSession(ctx, 47, sid); err != nil {
					t.Fatal(err)
				}
			}
			if level == slog.LevelInfo {
				if output.Len() != 0 {
					t.Fatalf("Info 不应输出接管明细 %s", output.String())
				}
				return
			}
			records := decodeJSONLogs(t, output.String())
			attached := findJSONLog(t, records, "msgq session attached")
			retired := findJSONLog(t, records, "msgq admission retired")
			if attached.Attrs["connectionID"] != float64(11) || attached.Attrs["instanceID"] != box.instanceID ||
				retired.Attrs["roleID"] != float64(47) || retired.Attrs["previousSessionID"] != float64(11) ||
				retired.Attrs["sessionID"] != float64(0) || retired.Attrs["attached"] != false {
				t.Fatalf("许可变更记录不符 %+v", records)
			}
			calls, changes := 0, 0
			for _, r := range records {
				switch r.Msg {
				case "msgq admission retired":
					changes++
				case "msgq terminate session RPC returned":
					if calls >= len(sessions) || r.Attrs["sessionID"] != float64(sessions[calls]) ||
						r.Attrs["targetInstanceID"] != box.instanceID || r.Attrs["grpcCode"] != "OK" {
						t.Fatalf("控制结果不符 %+v", r)
					}
					calls++
				}
			}
			if calls != len(sessions) || changes != 1 {
				t.Fatalf("控制调用 %d 次，实际撤销 %d 次", calls, changes)
			}
		})
	}
}

// 目录尚未观察到换代时，按旧地址新建的连接可能已经到达另一个 Gate。
func TestSessionControlRejectsStaleTargetAtSameEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mailbox := admissionServer(t)
	local, err := NewLocalSessionClient(mailbox)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := local.OpenMailboxStream(ctx, takeoverRequest(11, 1), func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	endpoint := startMailboxTestEndpoint(t, mailbox)
	directory := discovery.NewServiceDirectory()
	pool := testControlPool(t, directory)
	dial := func(id string) msgqpb.SessionControlServiceClient {
		t.Helper()
		instance := discovery.Instance{ID: id, Endpoint: endpoint, Services: []string{"gate"}, Status: discovery.StatusRunning}
		if err := directory.Replace([]discovery.Instance{instance}); err != nil {
			t.Fatal(err)
		}
		return msgqpb.NewSessionControlServiceClient(pool.Client().Target(id))
	}
	stale := dial("gate-old")
	end := &msgqpb.LogicalSessionRequest{RoleId: 47, SessionId: 11}
	if _, err := stale.TerminateLogicalSession(ctx, end); status.Code(err) != codes.Unavailable || rpc.IsNotSent(err) {
		t.Errorf("新实例未拒绝旧目标的撤销请求: %v", err)
	}
	current := dial(mailbox.instanceID)
	record, err := mailbox.InspectSession(ctx, 47)
	if err != nil || record.SessionID != 11 || !record.Attached || stream.Context().Err() != nil {
		t.Fatalf("新实例会话受损: %v, %v", record, err)
	}
	if _, err := current.TerminateLogicalSession(ctx, end); err != nil {
		t.Fatal(err)
	}
	record, err = mailbox.InspectSession(ctx, 47)
	if err != nil || record.SessionID != 0 || record.Attached {
		t.Fatalf("新目标未完成原 SID 的撤销: %+v, %v", record, err)
	}
}

func TestLogicalTerminationAllowsImmediateNewGate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := admissionServer(t)
	second, err := NewServer(ServerOptions{InstanceID: "gate-b", Store: first.store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := NewLocalSessionClient(first)
	b, _ := NewLocalSessionClient(second)
	closed := make(chan struct{})
	old, err := a.OpenMailboxStream(ctx, takeoverRequest(11, 1), func() { close(closed) })
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	controls := testControlRouter(t, first)
	if err := controls.TerminateLogicalSession(ctx, 47, 11); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	default:
		t.Fatal("旧 Gate 尚未确认关闭")
	}
	current, err := b.OpenMailboxStream(ctx, takeoverRequest(22, 2), nil)
	if err != nil {
		t.Fatalf("旧 Gate 已结束最后一个邮箱，新 Gate 接入失败: %v", err)
	}
	defer current.Close()
}

// 在旧 Gate 建好本地邮箱、读取最终许可时，模拟另一 Gate 已完成新代次接入。
type supersededGateStore struct {
	admissionTestStore
	newer AdmissionRecord
}

func (s *supersededGateStore) LoadAdmission(ctx context.Context, roleID int64) (AdmissionRecord, error) {
	record, err := s.admissionTestStore.LoadAdmission(ctx, roleID)
	if err == nil && record.SessionID == 11 && !record.Ready {
		if _, err := s.CompareAdmission(ctx, roleID, record, s.newer); err != nil {
			return AdmissionRecord{}, err
		}
		return s.admissionTestStore.LoadAdmission(ctx, roleID)
	}
	return record, err
}

func TestLateGateOpenCannotPublishOverNewAdmission(t *testing.T) {
	ctx := t.Context()
	store := &supersededGateStore{newer: AdmissionRecord{SessionID: 22, TicketOrder: 2, Attached: true, Ready: true,
		Header: SessionHeader{RoleID: 47, SessionID: 22, ConnectionID: 3}}}
	server, err := NewServer(ServerOptions{InstanceID: "A", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := NewLocalSessionClient(server)
	if _, err := client.OpenMailboxStream(ctx, takeoverRequest(11, 1), nil); !errors.Is(err, ErrSessionAdmission) {
		t.Fatalf("迟到的旧 Gate 完成接入: %v", err)
	}
	if got, err := store.LoadAdmission(ctx, 47); err != nil || got != store.newer {
		t.Fatalf("迟到的旧 Gate 改写了新接入: %+v, %v", got, err)
	}
}

func TestMailboxTakeoverWaitsForOldIngressClosure(t *testing.T) {
	mailbox := admissionServer(t)
	client, _ := NewLocalSessionClient(mailbox)
	entered, allow := make(chan struct{}), make(chan struct{})
	old, err := client.OpenMailboxStream(context.Background(), takeoverRequest(90, 1), func() { close(entered); <-allow })
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := client.OpenMailboxStream(context.Background(), takeoverRequest(20, 2), func() {})
		result <- err
	}()
	<-entered
	select {
	case err := <-result:
		t.Fatalf("closed before old ingress: %v", err)
	default:
	}
	close(allow)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if old.Context().Err() == nil {
		t.Fatal("old session still open")
	}
	_, err = client.OpenMailboxStream(context.Background(), takeoverRequest(100, 1), func() {})
	if !errors.Is(err, ErrSessionAdmission) {
		t.Fatalf("stale ticket: %v", err)
	}
}
func TestMailboxDetachRestoresButLogoutCannotFreshReplay(t *testing.T) {
	mailbox := admissionServer(t)
	client, _ := NewLocalSessionClient(mailbox)
	request := takeoverRequest(8, 3)
	session, err := client.OpenMailboxStream(context.Background(), request, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if err = session.Close(); err != nil {
		t.Fatal(err)
	}
	request.Restore = true
	request.Header.ConnectionID++
	session, err = client.OpenMailboxStream(context.Background(), request, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if err = session.Terminate(context.Background()); err != nil {
		t.Fatal(err)
	}
	request.Restore = false
	request.Header.ConnectionID++
	if _, err = client.OpenMailboxStream(context.Background(), request, func() {}); !errors.Is(err, ErrSessionAdmission) {
		t.Fatalf("replay: %v", err)
	}
}

func TestMailboxStopWaitsForDetachAndCanRetry(t *testing.T) {
	mailbox := admissionServer(t)
	client, _ := NewLocalSessionClient(mailbox)
	allow := make(chan struct{})
	entered := make(chan struct{})
	_, err := client.OpenMailboxStream(t.Context(), takeoverRequest(1, 1), func() { close(entered); <-allow })
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err = mailbox.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop: %v", err)
	}
	<-entered
	if _, found, err := mailbox.store.FindRole(t.Context(), 47); err != nil || !found {
		t.Fatalf("owner released before closure: %v %v", found, err)
	}
	close(allow)
	if err = mailbox.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, found, err := mailbox.store.FindRole(t.Context(), 47); err != nil || found {
		t.Fatalf("owner retained: %v %v", found, err)
	}
}

type failedReadyStore struct {
	admissionTestStore
	failOnce bool
}

func (s *failedReadyStore) CompareAdmission(ctx context.Context, roleID int64, old, next AdmissionRecord) (bool, error) {
	changed, err := s.admissionTestStore.CompareAdmission(ctx, roleID, old, next)
	if changed && next.Ready && next.Attached && s.failOnce {
		s.failOnce = false
		return false, errors.New("lost admission write response")
	}
	return changed, err
}
func TestMailboxFailedAdmissionWriteStillClosesRegisteredEndpoint(t *testing.T) {
	store := &failedReadyStore{failOnce: true}
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-1", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := NewLocalSessionClient(mailbox)
	closed := false
	if _, err = client.OpenMailboxStream(t.Context(), takeoverRequest(1, 1), func() { closed = true }); err == nil {
		t.Fatal("write failure hidden")
	}
	if closed {
		t.Fatal("Open 失败抢先关闭了返回错误所需的 socket")
	}
	record, err := mailbox.InspectSession(t.Context(), 47)
	if err != nil || record.Attached {
		t.Fatalf("uncleared attachment: %+v %v", record, err)
	}
	if mailbox.SessionCount() != 0 {
		t.Fatal("failed Open retained an unconsumable mailbox")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err = mailbox.Stop(ctx); err != nil {
		t.Fatalf("failed admission blocks stop: %v", err)
	}
}

func TestMailboxOldConnectionCannotTerminateRestoredSession(t *testing.T) {
	mailbox := admissionServer(t)
	client, _ := NewLocalSessionClient(mailbox)
	request := takeoverRequest(1, 1)
	old, err := client.OpenMailboxStream(t.Context(), request, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	request.Restore = true
	request.Header.ConnectionID = 2
	request.Admission.ExpiresAt = time.Now().Add(-time.Hour)
	current, err := client.OpenMailboxStream(t.Context(), request, func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if err = old.Terminate(t.Context()); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("stale Terminate: %v", err)
	}
	if err = current.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// 旧物理连接已经关闭但其流接入尚未收尾时，恢复应交给 MsgQ 仲裁。
func TestMailboxRestoreBeforeOldClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mailbox := admissionServer(t)
	client, _ := NewLocalSessionClient(mailbox)
	entered, allow := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-allow:
		default:
			close(allow)
		}
	}()
	request := takeoverRequest(11, 1)
	old, err := client.OpenMailboxStream(ctx, request, func() { close(entered); <-allow })
	if err != nil {
		t.Fatal(err)
	}
	request.Restore = true
	request.Header.ConnectionID = 2
	type result struct {
		session MailboxStreamSession
		err     error
	}
	opened := make(chan result, 1)
	go func() {
		session, err := client.OpenMailboxStream(ctx, request, func() {})
		opened <- result{session, err}
	}()
	select {
	case <-entered:
	case got := <-opened:
		t.Fatalf("恢复未经过旧入口关闭协调: %v", got.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case got := <-opened:
		t.Fatalf("旧入口未关闭就完成恢复: %v", got.err)
	default:
	}
	close(allow)
	var current MailboxStreamSession
	select {
	case got := <-opened:
		if got.err != nil {
			t.Fatal(got.err)
		}
		current = got.session
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer current.Close()
	if err = old.Terminate(ctx); !errors.Is(err, ErrSessionChanged) {
		t.Fatalf("旧连接终止影响新接入: %v", err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = mailbox.PubSession(ctx, 11, []byte("restored")); err != nil {
		t.Fatal(err)
	}
	message, err := current.Recv()
	if err != nil || string(message.Payload) != "restored" {
		t.Fatalf("旧接入收尾破坏新接入下行: %+v %v", message, err)
	}
	if err = current.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineLogoutDoesNotAllocateOwnerOrDial(t *testing.T) {
	store := &admissionTestStore{records: map[int64]AdmissionRecord{47: {SessionID: 1, TicketOrder: 7, Ready: true, Header: SessionHeader{RoleID: 47, SessionID: 1, ConnectionID: 1}}}}
	directory := discovery.NewServiceDirectory()
	router, err := NewSessionControlRouter("msgq", directory, store, forbidControlCall{t})
	if err != nil {
		t.Fatal(err)
	}
	if err = router.TerminateLogicalSession(t.Context(), 47, 1); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.FindRole(t.Context(), 47); err != nil || found {
		t.Fatalf("allocated owner: %v %v", found, err)
	}
	record, err := store.LoadAdmission(t.Context(), 47)
	if err != nil || record.SessionID != 0 || record.TicketOrder != 7 {
		t.Fatalf("watermark: %+v %v", record, err)
	}
}

func TestMailboxStopNotifiesOtherRolesBeforeWaitingAndRetainsAllOwnersOnFailure(t *testing.T) {
	mailbox := admissionServer(t)
	client, _ := NewLocalSessionClient(mailbox)
	notified := make(chan int, 2)
	allow := make(chan struct{})
	for i := 1; i <= 2; i++ {
		request := takeoverRequest(int64(i), 1)
		request.Header.RoleID = int64(i)
		_, err := client.OpenMailboxStream(t.Context(), request, func() {
			notified <- i
			if i == 1 {
				<-allow
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- mailbox.Stop(ctx) }()
	seen := map[int]bool{}
	for range 2 {
		select {
		case id := <-notified:
			seen[id] = true
		case <-time.After(time.Second):
			t.Fatal("关闭等待阻止了其他角色收到撤销")
		}
	}
	if !seen[1] || !seen[2] {
		t.Fatal(seen)
	}
	if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	for id := int64(1); id <= 2; id++ {
		if _, found, err := mailbox.store.FindRole(t.Context(), id); err != nil || !found {
			t.Fatalf("partial stop released owner %d: %v %v", id, found, err)
		}
	}
	close(allow)
	if err := mailbox.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestFailedRestoreAdmissionKeepsUnacknowledgedMailbox(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := &failedReadyStore{}
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-1", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := NewLocalSessionClient(mailbox)
	request := takeoverRequest(1, 1)
	original, err := client.OpenMailboxStream(ctx, request, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = mailbox.PubSession(ctx, 1, []byte("keep across failed restore")); err != nil {
		t.Fatal(err)
	}
	if err = original.Close(); err != nil {
		t.Fatal(err)
	}
	store.failOnce = true
	request.Restore = true
	request.Header.ConnectionID = 2
	if _, err = client.OpenMailboxStream(ctx, request, func() {}); err == nil {
		t.Fatal("restore CAS failure hidden")
	}

	if mailbox.SessionCount() != 1 {
		t.Fatal("failed restore deleted original mailbox")
	}
	request.Header.ConnectionID = 3
	current, err := client.OpenMailboxStream(ctx, request, func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	message, err := current.Recv()
	if err != nil || message.Seq != 1 || string(message.Payload) != "keep across failed restore" {
		t.Fatalf("restored downlink: %+v %v", message, err)
	}
}

func TestConcurrentNonForceAdmissionKeepsOneSession(t *testing.T) {
	mailbox := admissionServer(t)
	client, err := NewLocalSessionClient(mailbox)
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		sid int64
		err error
	}
	barrier := make(chan struct{})
	results := make(chan outcome, 2)
	for sid := int64(1); sid <= 2; sid++ {
		go func() {
			<-barrier
			request := takeoverRequest(sid, sid)
			request.Admission.Policy = RejectExisting
			_, err := client.OpenMailboxStream(t.Context(), request, func() {})
			results <- outcome{sid: sid, err: err}
		}()
	}
	close(barrier)
	var winner int64
	for range 2 {
		result := <-results
		if result.err == nil {
			if winner != 0 {
				t.Fatal("非强制并发接入同时成功")
			}
			winner = result.sid
		} else if !errors.Is(result.err, ErrSessionOccupied) && !errors.Is(result.err, ErrSessionAdmission) {
			t.Fatal(result.err)
		}
	}
	current, err := mailbox.InspectSession(t.Context(), 47)
	if err != nil || winner == 0 || current.SessionID != winner || current.TicketOrder != winner || !current.Ready || !current.Attached || mailbox.SessionCount() != 1 {
		t.Fatalf("非强制接入结果 winner=%d admission=%+v err=%v", winner, current, err)
	}
	if err := mailbox.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}
