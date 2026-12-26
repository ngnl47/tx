package msgq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
	"google.golang.org/grpc"
)

func testControlPool(t *testing.T, dir *discovery.ServiceDirectory) *rpc.ClientPool {
	t.Helper()
	pool := rpc.NewClient(dir)
	t.Cleanup(func() {
		if err := pool.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return pool
}

func testControlRouter(t *testing.T, box *Server) *SessionControlRouter {
	t.Helper()
	dir := discovery.NewServiceDirectory()
	if err := dir.Replace([]discovery.Instance{{
		ID: box.instanceID, Services: []string{"gate"}, Status: discovery.StatusRunning,
		Endpoint: startMailboxTestEndpoint(t, box),
	}}); err != nil {
		t.Fatal(err)
	}
	router, err := NewSessionControlRouter("gate", dir, box.store, testControlPool(t, dir).Client())
	if err != nil {
		t.Fatal(err)
	}
	return router
}

type forbidControlCall struct{ t *testing.T }

func (c forbidControlCall) Target(id string) grpc.ClientConnInterface {
	c.t.Fatalf("不应向实例 %s 发起调用", id)
	return nil
}

func TestOnlyRunningGateCanReceiveSessionControl(t *testing.T) {
	store := &admissionTestStore{records: map[int64]AdmissionRecord{47: {SessionID: 11, Attached: true}}}
	if _, err := store.ClaimRole(t.Context(), RoleBinding{RoleID: 47, InstanceID: "old", Generation: "1"}); err != nil {
		t.Fatal(err)
	}
	dir := discovery.NewServiceDirectory()
	router, err := NewSessionControlRouter("gate", dir, store, forbidControlCall{t})
	if err != nil {
		t.Fatal(err)
	}
	for _, instance := range []discovery.Instance{
		{ID: "old", Services: []string{"game"}, Status: discovery.StatusRunning, Endpoint: "127.0.0.1:8001"},
		{ID: "old", Services: []string{"gate"}, Status: discovery.StatusDraining, Endpoint: "127.0.0.1:8002"},
		{ID: "new", Services: []string{"gate"}, Status: discovery.StatusRunning, Endpoint: "127.0.0.1:8002"},
	} {
		if err := dir.Replace([]discovery.Instance{instance}); err != nil {
			t.Fatal(err)
		}
		if err := router.TerminateLogicalSession(t.Context(), 47, 11); !errors.Is(err, ErrRouteUnavailable) {
			t.Fatalf("非目标实例应拒绝控制请求，登记 %+v，错误 %v", instance, err)
		}
	}
	record, err := router.InspectSession(t.Context(), 47)
	if err != nil || record.SessionID != 11 || !record.Attached {
		t.Fatalf("未发出请求却改动许可 %+v %v", record, err)
	}
}

// 旧 Gate 已撤销原 SID，回执仍在途中。有效目录摘除不能打断这次交付。
func TestRetiredGateCompletesInFlightTermination(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	box := admissionServer(t)
	local, _ := NewLocalSessionClient(box)
	old, err := local.OpenMailboxStream(ctx, takeoverRequest(11, 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()

	held, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	var calls atomic.Int32
	endpoint := startMailboxTestEndpoint(t, box, grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if calls.Add(1) == 1 {
			close(held)
		}
		select {
		case <-release:
			return resp, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	dir := discovery.NewServiceDirectory()
	if err := dir.Replace([]discovery.Instance{{ID: box.instanceID, Endpoint: endpoint, Services: []string{"gate"}, Status: discovery.StatusRunning}}); err != nil {
		t.Fatal(err)
	}
	pool := testControlPool(t, dir)
	router, err := NewSessionControlRouter("gate", dir, box.store, pool.Client())
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- router.TerminateLogicalSession(ctx, 47, 11) }()
	select {
	case <-held:
	case err := <-result:
		t.Fatalf("未进入目标 Gate 就返回 %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	record, err := box.InspectSession(ctx, 47)
	if err != nil || record.SessionID != 0 || record.Attached || old.Context().Err() == nil {
		t.Fatalf("原 SID 未实际撤销 %+v %v", record, err)
	}
	if err := dir.Replace(nil); err != nil {
		t.Fatal(err)
	}
	// 关闭的等待者先超时，不能提前释放仍被本次调用借用的连接。
	short, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stop()
	if err := pool.Drain(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("回包前排水提前结束 %v", err)
	}
	resume()
	if err := <-result; err != nil || calls.Load() != 1 {
		t.Fatalf("回执丢失或重复执行 %v，执行次数 %d", err, calls.Load())
	}
	if err := pool.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}
