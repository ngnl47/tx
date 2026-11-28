package dueregistry_test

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

	dueetcd "github.com/dobyte/due/registry/etcd/v2"
	"github.com/dobyte/due/v2/registry"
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
	addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD")
	if addr == "" {
		t.Skip("请指定本原型独占的临时 etcd，压缩会影响整套 etcd 历史")
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{addr}, DialTimeout: time.Second, DialOptions: opts})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func backend(t *testing.T, c *clientv3.Client, ns string) *dueetcd.Registry {
	r := dueetcd.NewRegistry(dueetcd.WithClient(c), dueetcd.WithNamespace(ns), dueetcd.WithTimeout(time.Second), dueetcd.WithLeaseTTL(5*time.Second))
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func member(id, state string) *registry.ServiceInstance {
	return &registry.ServiceInstance{Name: "game", ID: id, State: state}
}

func readBack(t *testing.T, ctx context.Context, c *clientv3.Client, ns string, want map[string]string) int64 {
	t.Helper()
	res, err := c.Get(ctx, "/"+ns+"/game/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, kv := range res.Kvs {
		var m registry.ServiceInstance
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

func next(t *testing.T, ctx context.Context, w registry.Watcher) map[string]string {
	t.Helper()
	type result struct {
		list []*registry.ServiceInstance
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		list, err := w.Next()
		ch <- result{list, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatal(r.err)
		}
		states := map[string]string{}
		for _, m := range r.list {
			states[m.ID] = m.State
		}
		return states
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}

func TestFirstMembershipAfterReconnect(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprintf("compacted=%t", compact), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ns := fmt.Sprintf("tx-due-contract-%d", time.Now().UnixNano())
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
			got := next(t, ctx, w)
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
	ns := fmt.Sprintf("tx-due-contract-%d", time.Now().UnixNano())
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

func TestDeregisterEitherOperationConfirmsRemoval(t *testing.T) {
	for _, suffix := range []string{"/DeleteRange", "/LeaseRevoke"} {
		t.Run(strings.TrimPrefix(suffix, "/"), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ns := fmt.Sprintf("tx-due-contract-%d", time.Now().UnixNano())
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
