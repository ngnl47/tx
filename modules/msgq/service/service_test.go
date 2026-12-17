package msgqservice

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/lifecycle"
	txmetrics "github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/modules/discovery"
	txmsgq "github.com/ngnl47/tx/modules/msgq"
	txrpc "github.com/ngnl47/tx/modules/rpc"
)

func startMailboxService(t *testing.T, options Options, admission lifecycle.Admission) *Service {
	t.Helper()
	root := lifecycle.NewWaitGroupContext(context.Background())
	t.Cleanup(func() {
		root.Cancel()
		root.WaitDoneAndWaitGroupWait()
	})
	host, err := txrpc.NewHost("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { host.Stop(context.Background()) })
	service, err := New(options, Dependencies{
		StartupAdmission: admission,
		Tasks:            root, RPC: host, Instance: discovery.Instance{ID: "msgq-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := service.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return service
}

func TestServiceStartsWithExplicitDependencies(t *testing.T) {
	var ready atomic.Bool
	service := startMailboxService(t, Options{
		Store: newMemoryStore(), MaxBacklogMessages: 4,
		MaxTotalBacklogBytes: 128, ReplayReclaimWatermark: 96,
	}, lifecycle.AdmissionFunc(func() (func(), error) {
		if !ready.Load() {
			return nil, lifecycle.ErrNotReady
		}
		return func() {}, nil
	}))
	header := txmsgq.SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
	local, err := service.SessionClient()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := local.OpenMailboxStream(t.Context(), txmsgq.InitRequest{Header: header}, nil); !errors.Is(err, lifecycle.ErrNotReady) {
		t.Fatalf("装配期间创建了邮箱: %v", err)
	}
	ready.Store(true)
	checkMailbox := func(sessions, budget int) {
		t.Helper()
		response := httptest.NewRecorder()
		txmetrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		for name, want := range map[string]int{
			"mailbox_source_available": 1, "replay_budget_source_available": 1,
			"sessions": sessions, "replay_budget_bytes": budget,
		} {
			if !strings.Contains(response.Body.String(), fmt.Sprintf("\ntx_msgq_%s %d\n", name, want)) {
				t.Errorf("SID 总数 %d，计费 %d 时未找到 tx_msgq_%s %d", sessions, budget, name, want)
			}
		}
	}
	checkMailbox(0, 0)
	conn, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	stream, err := local.OpenMailboxStream(conn, txmsgq.InitRequest{Header: header}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := service.mailbox.PubSession(context.Background(), header.SessionID, []byte("down")); err != nil {
		t.Fatalf("PubSession returned error: %v", err)
	}
	message, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	checkMailbox(1, 68)
	// 物理连接先断，旧 CID 的解绑可能迟于新 CID 恢复。
	disconnect()
	checkMailbox(1, 68)
	header.ConnectionID++
	restored, err := local.OpenMailboxStream(t.Context(), txmsgq.InitRequest{Header: header, Restore: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if replay, err := restored.Recv(); err != nil || replay.Seq != message.Seq {
		t.Fatal("短断恢复应回放同一条未确认消息", replay, err)
	}
	checkMailbox(1, 68)
	if err := restored.Ack(t.Context(), message.Seq); err != nil {
		t.Fatal(err)
	}
	checkMailbox(1, 0)
	if err := restored.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkMailbox(0, 0)
	if err := service.Stop(context.Background()); err != nil {
		t.Fatalf("Stop returned error: %v", err)
	}
	response := httptest.NewRecorder()
	txmetrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	for _, metric := range []string{"tx_msgq_mailbox_source_available 0\n", "tx_msgq_replay_budget_source_available 0\n", "tx_msgq_sessions 0\n"} {
		if !strings.Contains(response.Body.String(), metric) {
			t.Fatalf("关闭后应注销邮箱和预算来源，缺少 %s", metric)
		}
	}
}

type pendingCreateStore struct {
	*memoryStore
	entered chan struct{}
}

func (s *pendingCreateStore) Create(ctx context.Context, _ txmsgq.SessionBinding) (bool, error) {
	close(s.entered)
	<-ctx.Done()
	return false, ctx.Err()
}

func TestMailboxScrapeDuringCreate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int64
		available int
	}{
		{"关闭预算", 0, 0},
		{"开启预算但关闭主动回收", 128, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &pendingCreateStore{newMemoryStore(), make(chan struct{})}
			service := startMailboxService(t, Options{Store: store, MaxBacklogMessages: 4, MaxTotalBacklogBytes: tc.limit}, nil)
			// 新 SID 已登记，Create 持有邮箱锁。超时仅用于解除锁等待，正常抓取应在主动取消前完成。
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			created := make(chan error, 1)
			go func() {
				header := txmsgq.SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}
				created <- service.mailbox.Init(ctx, txmsgq.InitRequest{Header: header})
			}()
			select {
			case err := <-created:
				t.Fatalf("未进入 Create 就返回了 %v", err)
			case <-store.entered:
			}
			response := httptest.NewRecorder()
			txmetrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
			cancel()
			if err := <-created; !errors.Is(err, context.Canceled) || service.mailbox.SessionCount() != 0 {
				t.Fatalf("抓取应独立完成，随后取消创建并撤销预登记，实际错误 %v", err)
			}
			for _, want := range []string{"tx_msgq_sessions 1", "tx_msgq_mailbox_source_available 1",
				fmt.Sprintf("tx_msgq_replay_budget_source_available %d", tc.available)} {
				if !strings.Contains(response.Body.String(), "\n"+want+"\n") {
					t.Errorf("初始化期间缺少 %s", want)
				}
			}
		})
	}
}

type memoryStore struct {
	roleTestStore
	bindings map[int64]txmsgq.SessionBinding
}

func newMemoryStore() *memoryStore {
	return &memoryStore{bindings: make(map[int64]txmsgq.SessionBinding)}
}

func (store *memoryStore) Create(_ context.Context, binding txmsgq.SessionBinding) (bool, error) {
	if _, exists := store.bindings[binding.SessionID]; exists {
		return false, nil
	}
	store.bindings[binding.SessionID] = binding
	return true, nil
}

func (store *memoryStore) Rebind(_ context.Context, expected, replacement txmsgq.SessionBinding) (bool, error) {
	current, exists := store.bindings[expected.SessionID]
	if !exists || current != expected {
		return false, nil
	}
	store.bindings[replacement.SessionID] = replacement
	return true, nil
}

func (store *memoryStore) Find(_ context.Context, sessionID int64) (txmsgq.SessionBinding, bool, error) {
	binding, exists := store.bindings[sessionID]
	return binding, exists, nil
}

func (store *memoryStore) Refresh(_ context.Context, binding txmsgq.SessionBinding) (bool, error) {
	current, exists := store.bindings[binding.SessionID]
	return exists && current == binding, nil
}

func (store *memoryStore) Unbind(_ context.Context, binding txmsgq.SessionBinding) (bool, error) {
	current, exists := store.bindings[binding.SessionID]
	if !exists || current != binding {
		return false, nil
	}
	delete(store.bindings, binding.SessionID)
	return true, nil
}

func TestServiceStopRetainsMailboxAndMetricsUntilClosureConfirmed(t *testing.T) {
	store := newMemoryStore()
	mailbox, err := txmsgq.NewServer(txmsgq.ServerOptions{InstanceID: "msgq-1", Store: store, MaxBacklogMessages: 4})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := txmsgq.NewLocalSessionClient(mailbox)
	removed := 0
	service := &Service{mailbox: mailbox, client: client, removeMetrics: func() { removed++ }}
	allow, entered := make(chan struct{}), make(chan struct{})
	_, err = client.OpenMailboxStream(t.Context(), txmsgq.InitRequest{Header: txmsgq.SessionHeader{RoleID: 1, SessionID: 2, ConnectionID: 3}}, func() { close(entered); <-allow })
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err = service.Stop(ctx)
	if !errors.Is(err, component.ErrStopDeferred) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop must retain dependencies: %v", err)
	}
	<-entered
	if service.mailbox != mailbox || removed != 0 {
		t.Fatal("incomplete stop discarded mailbox or metrics")
	}
	if _, found, err := store.FindRole(t.Context(), 1); err != nil || !found {
		t.Fatalf("owner prematurely released: %v %v", found, err)
	}
	close(allow)
	if err = service.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if service.mailbox != nil || removed != 1 {
		t.Fatal("successful stop retained mailbox or repeated metrics cleanup")
	}
	if err = service.Stop(t.Context()); err != nil || removed != 1 {
		t.Fatalf("repeated stop: %d %v", removed, err)
	}
}
