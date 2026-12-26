package membership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// 隔离这个客户端的所有 TCP 连接。写入方和独立读回使用另一个客户端。
type link struct {
	mu      sync.Mutex
	blocked bool
	conns   []net.Conn
}

func (l *link) dial(ctx context.Context, addr string) (net.Conn, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.blocked {
		return nil, errors.New("契约测试已断开该链路")
	}
	c, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err == nil {
		l.conns = append(l.conns, c)
	}
	return c, err
}

func (l *link) setBlocked(blocked bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.blocked = blocked
	if blocked {
		for _, c := range l.conns {
			_ = c.Close()
		}
		l.conns = nil
	}
}

func client(t *testing.T, opts ...grpc.DialOption) *clientv3.Client {
	t.Helper()
	addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD")
	if addr == "" {
		t.Skip("请指定本用例独占的临时 etcd，压缩会影响整套 etcd 历史")
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{addr}, DialTimeout: time.Second, DialOptions: opts})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func backend(t *testing.T, c *clientv3.Client, ns string) *Handle {
	r := newHandle(c, ns)
	r.timeout = time.Second
	r.leaseTTL = 5 * time.Second
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func member(id, state string) *Member {
	return &Member{Name: "game", ID: id, State: state}
}

func readBack(t *testing.T, ctx context.Context, c *clientv3.Client, ns string, want map[string]string) int64 {
	t.Helper()
	res, err := c.Get(ctx, "/"+ns+"/game/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, kv := range res.Kvs {
		var m Member
		if err := json.Unmarshal(kv.Value, &m); err != nil {
			t.Fatal(err)
		}
		got[m.ID] = m.State
	}
	if !maps.Equal(got, want) {
		t.Fatalf("etcd 实际成员 %v，期望 %v", got, want)
	}
	return res.Header.Revision
}

func nextSnapshot(t *testing.T, ctx context.Context, w *Watcher) ([]*Member, error) {
	t.Helper()
	type result struct {
		list []*Member
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		list, err := w.Next()
		ch <- result{list, err}
	}()
	select {
	case r := <-ch:
		return r.list, r.err
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil, ctx.Err()
	}
}

func next(t *testing.T, ctx context.Context, w *Watcher) map[string]string {
	t.Helper()
	list, err := nextSnapshot(t, ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	return memberStates(list)
}

func memberStates(list []*Member) map[string]string {
	states := map[string]string{}
	for _, m := range list {
		states[m.ID] = m.State
	}
	return states
}

func TestFirstMembershipAfterReconnect(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprintf("compacted=%t", compact), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ns := fmt.Sprintf("tx-registry-contract-%d", time.Now().UnixNano())
			raw := client(t)
			writer := backend(t, raw, ns)
			put := func(id, state string) {
				t.Helper()
				if err := writer.Register(ctx, member(id, state)); err != nil {
					t.Fatal(err)
				}
			}
			put("A", "running")
			put("C", "starting")

			var wire link
			var ranges atomic.Int32
			countRanges := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				err := call(ctx, method, req, reply, cc, opts...)
				if err == nil && strings.HasSuffix(method, "/Range") {
					ranges.Add(1)
				}
				return err
			})
			observer := backend(t, client(t, grpc.WithContextDialer(wire.dial), countRanges), ns)
			w, err := observer.Watch(ctx, "game")
			if err != nil {
				t.Fatal(err)
			}
			defer w.Stop()
			if got := next(t, ctx, w); !maps.Equal(got, map[string]string{"A": "running", "C": "starting"}) {
				t.Fatalf("首份快照 %v", got)
			}
			// 先消费一个真实 Watch 更新，避免把首次 Get 当成已建立增量订阅的证据。
			put("C", "running")
			if got := next(t, ctx, w); !maps.Equal(got, map[string]string{"A": "running", "C": "running"}) {
				t.Fatalf("断线前名单 %v", got)
			}
			before := ranges.Load()
			wire.setBlocked(true)
			if err := writer.Deregister(ctx, member("A", "running")); err != nil {
				t.Fatal(err)
			}
			put("B", "running")
			put("C", "draining")
			want := map[string]string{"B": "running", "C": "draining"}
			rev := readBack(t, ctx, raw, ns, want)
			if compact {
				if _, err := raw.Compact(ctx, rev, clientv3.WithCompactPhysical()); err != nil {
					t.Fatal(err)
				}
			}

			wire.setBlocked(false)
			// 压缩会打断增量订阅。恢复前可以看见一次失效通知，也可以直接读到已对账的名单。
			list, err := nextSnapshot(t, ctx, w)
			if errors.Is(err, ErrDirectoryUnavailable) {
				if list != nil {
					t.Fatal("失效通知携带了可被误作摘除的快照", list)
				}
				list, err = nextSnapshot(t, ctx, w)
			}
			if err != nil {
				t.Fatal(err)
			}
			got := memberStates(list)
			delta := ranges.Load() - before
			t.Logf("断线中提交至 revision=%d，恢复首份=%v，观察方恢复时成功 Range 次数=%d", rev, got, delta)
			if !maps.Equal(got, want) || (compact && delta == 0) {
				t.Fatalf("首份名单或压缩后全量恢复不符")
			}
			put("B", "draining")
			if got := next(t, ctx, w); !maps.Equal(got, map[string]string{"B": "draining", "C": "draining"}) {
				t.Fatalf("恢复后的后续 Watch 更新 %v", got)
			}
		})
	}
}

func TestDeregisterReturnsUnconfirmedRemoval(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ns := fmt.Sprintf("tx-registry-contract-%d", time.Now().UnixNano())
	raw := client(t)
	var wire link
	writer := backend(t, client(t, grpc.WithContextDialer(wire.dial)), ns)
	m := member("A", "running")
	if err := writer.Register(ctx, m); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"A": "running"}
	readBack(t, ctx, raw, ns, want)
	wire.setBlocked(true)
	closeCtx, end := context.WithTimeout(ctx, 500*time.Millisecond)
	start := time.Now()
	err := writer.Deregister(closeCtx, m)
	end()
	elapsed := time.Since(start)
	rev := readBack(t, ctx, raw, ns, want)
	t.Logf("注销返回=%v，耗时=%v，独立读回 revision=%d 时 A 仍在", err, elapsed, rev)
	if !errors.Is(err, context.DeadlineExceeded) || elapsed >= time.Second {
		t.Fatalf("应保留原 500 ms 期限并返回超时，实际耗时 %v，错误 %v", elapsed, err)
	}

	wire.setBlocked(false)
	// 链路恢复后等待原租约自行到期；续租若仍在运行，成员键就不会按期消失。
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	events := raw.Watch(watchCtx, "/"+ns+"/game/A", clientv3.WithRev(rev+1))
	select {
	case response, ok := <-events:
		if !ok || response.Err() != nil || len(response.Events) != 1 || response.Events[0].Type != clientv3.EventTypeDelete {
			t.Fatalf("预期旧成员随租约到期被摘除，实际 %+v", response)
		}
	case <-ctx.Done():
		t.Fatal("旧成员未在租约到期后摘除")
	}
	stopWatch()
	if err := writer.Register(ctx, member("A", "draining")); err != nil {
		t.Fatalf("失败收尾后重新登记：%v", err)
	}
	readBack(t, ctx, raw, ns, map[string]string{"A": "draining"})
	if err := writer.Deregister(ctx, m); err != nil {
		t.Fatal(err)
	}
	readBack(t, ctx, raw, ns, nil)
}

func TestDeregisterRetriesUnconfirmedRemoval(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ns := fmt.Sprintf("tx-retry-%d", time.Now().UnixNano())
	raw := client(t)
	r := backend(t, client(t), ns)
	m := member("A", "draining")
	if err := r.Register(ctx, m); err != nil {
		t.Fatal(err)
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	for i := 1; i <= 2; i++ {
		err := r.Deregister(stopped, m)
		readBack(t, ctx, raw, ns, map[string]string{"A": "draining"})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("第 %d 次注销未确认却返回 %v", i, err)
		}
	}
	if err := r.Deregister(ctx, m); err != nil {
		t.Fatal(err)
	}
	readBack(t, ctx, raw, ns, nil)
}

func TestLateDeregisterPreservesNewLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ns := fmt.Sprintf("tx-generation-%d", time.Now().UnixNano())
	raw := client(t)
	old, next := backend(t, client(t), ns), backend(t, client(t), ns)
	m := member("A", "draining")
	if err := old.Register(ctx, m); err != nil {
		t.Fatal(err)
	}
	if err := next.Register(ctx, member("A", "running")); err != nil {
		t.Fatal(err)
	}
	if err := old.Deregister(ctx, m); err != nil {
		t.Fatal(err)
	}
	readBack(t, ctx, raw, ns, map[string]string{"A": "running"})
}

// Hang 已写入，但回执和当次补偿都失败。注销不能只根据上次确认的 Work 租约宣告完成。
func TestDeregisterAfterLostUpdateReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ns := fmt.Sprintf("tx-lost-update-%d", time.Now().UnixNano())
	raw := client(t)
	var blocked atomic.Bool
	failure := errors.New("测试丢失更新回执并阻断租约撤销")
	interceptor := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if blocked.Load() && strings.HasSuffix(method, "/LeaseRevoke") {
			return failure
		}
		err := call(ctx, method, req, reply, cc, opts...)
		if blocked.Load() && err == nil && strings.HasSuffix(method, "/Put") {
			return failure
		}
		return err
	})
	r := backend(t, client(t, interceptor), ns)
	if err := r.Register(ctx, member("A", "work")); err != nil {
		t.Fatal(err)
	}
	blocked.Store(true)
	m := member("A", "hang")
	if err := r.Register(ctx, m); !errors.Is(err, failure) {
		t.Fatalf("未丢失更新回执 %v", err)
	}
	readBack(t, ctx, raw, ns, map[string]string{"A": "hang"})
	if err := r.Deregister(ctx, m); !errors.Is(err, failure) {
		t.Fatalf("补偿仍失败时不能确认注销 %v", err)
	}
	blocked.Store(false)
	if err := r.Deregister(ctx, m); err != nil {
		t.Fatal(err)
	}
	readBack(t, ctx, raw, ns, nil)
}

func TestDeregisterEitherOperationConfirmsRemoval(t *testing.T) {
	for _, suffix := range []string{"/Txn", "/LeaseRevoke"} {
		t.Run(strings.TrimPrefix(suffix, "/"), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ns := fmt.Sprintf("tx-registry-contract-%d", time.Now().UnixNano())
			raw := client(t)
			var faults atomic.Int32
			failOne := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if strings.HasSuffix(method, suffix) {
					faults.Add(1)
					return errors.New("契约测试阻断 " + suffix)
				}
				return call(ctx, method, req, reply, cc, opts...)
			})
			writer := backend(t, client(t, failOne), ns)
			m := member("A", "running")
			if err := writer.Register(ctx, m); err != nil {
				t.Fatal(err)
			}
			readBack(t, ctx, raw, ns, map[string]string{"A": "running"})
			if err := writer.Deregister(ctx, m); err != nil {
				t.Fatalf("另一路径已摘除，注销应成功：%v", err)
			}
			if faults.Load() == 0 {
				t.Fatal("未触发指定故障")
			}
			readBack(t, ctx, raw, ns, nil)
		})
	}
}

// 同一成员快照的观察方互不影响，建立调用取消和最后一个订阅取消分开处理。
func TestWatchLifetime(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	c := client(t)
	r := backend(t, c, fmt.Sprintf("tx-lifetime-%d", time.Now().UnixNano()))
	ln, ep, err := transport.ListenEndpoint("oneway", "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	m := member("A", "starting")
	m.Endpoint = ep
	m.Metadata = map[string]string{"zone": "a"}
	m.Routes = []Route{{ID: 777, Internal: true, Authorized: true}}
	if err := r.Register(ctx, m); err != nil {
		t.Fatal(err)
	}
	setup, end := context.WithCancel(ctx)
	first, err := r.Watch(setup, "game")
	end()
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.Watch(ctx, "game")
	if err != nil {
		t.Fatal(err)
	}
	if first.group != second.group {
		t.Fatal("重复观察")
	}
	list, err := first.Next()
	if err != nil || len(list) != 1 {
		t.Fatal(list, err)
	}
	list[0].Routes[0].ID = 0
	list[0].Metadata["zone"] = "changed"
	peers, err := second.Next()
	if err != nil || len(peers) != 1 || peers[0].Endpoint != "oneway://"+ln.Addr().String()+"?is_secure=false" || peers[0].Metadata["zone"] != "a" || peers[0].Routes[0].ID != 777 {
		t.Fatal("快照未隔离", peers, err)
	}
	if err := r.Register(ctx, member("A", "running")); err != nil {
		t.Fatal(err)
	}
	if got := next(t, ctx, first); got["A"] != "running" {
		t.Fatal(got)
	}
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}
	if got := next(t, ctx, second); got["A"] != "running" {
		t.Fatal(got)
	}
	blocked := make(chan error, 1)
	go func() { _, e := second.Next(); blocked <- e }()
	if err := second.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-blocked:
		if !errors.Is(e, ErrWatcherStopped) {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-second.group.done:
	default:
		t.Fatal("最后一个观察者退出仍有任务")
	}
	last, err := r.Watch(ctx, "game")
	if err != nil || last.group == second.group {
		t.Fatal(err)
	}
	if got := next(t, ctx, last); got["A"] != "running" {
		t.Fatal(got)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-last.group.done:
	default:
		t.Fatal("Handle 关闭返回时成员观察任务仍未退出")
	}
	if _, err := last.Next(); !errors.Is(err, ErrWatcherStopped) {
		t.Fatal(err)
	}
	if _, err := r.Watch(ctx, "game"); !errors.Is(err, ErrWatcherStopped) {
		t.Fatal(err)
	}
	readBack(t, ctx, c, r.namespace, nil)
}

// 模拟失租后重建请求正在等待网络。注销应取消重建，不应继承重建的独立超时。
func TestDeregisterDuringRenewal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	active := make(chan struct{})
	var grants atomic.Int32
	delay := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if strings.HasSuffix(method, "/LeaseGrant") && grants.Add(1) == 2 {
			close(active)
			<-ctx.Done()
			return ctx.Err()
		}
		return call(ctx, method, req, reply, cc, opts...)
	})
	raw := client(t)
	r := backend(t, client(t, delay), fmt.Sprintf("tx-renewal-%d", time.Now().UnixNano()))
	m := member("A", "running")
	if err := r.Register(ctx, m); err != nil {
		t.Fatal(err)
	}
	res, err := raw.Get(ctx, r.prefix(m.Name)+m.ID)
	if err != nil || len(res.Kvs) != 1 {
		t.Fatal(err)
	}
	if _, err := raw.Revoke(ctx, clientv3.LeaseID(res.Kvs[0].Lease)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-active:
	case <-ctx.Done():
		t.Fatal("未进入重建", ctx.Err())
	}
	stop, end := context.WithTimeout(ctx, 500*time.Millisecond)
	defer end()
	start := time.Now()
	if err = r.Deregister(stop, m); err != nil || stop.Err() != nil {
		t.Fatal("注销被重建请求阻塞", err, stop.Err())
	}
	t.Logf("重建阻塞期间注销耗时 %s", time.Since(start))
	readBack(t, ctx, raw, r.namespace, nil)
}
