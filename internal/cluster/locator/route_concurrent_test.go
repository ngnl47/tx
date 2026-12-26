package locator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func testRouteLocator(t *testing.T) (*Locator, context.Context) {
	t.Helper()
	db := redis.NewClient(&redis.Options{Addr: testRedis(t), DB: 13})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	l := New(ctx, db, "tx-route-"+rand.Text())
	t.Cleanup(func() {
		cancel()
		l.Close()
		defer db.Close()
		if err := db.Del(context.Background(), fmt.Sprintf(userNodeKey, l.prefix, 42)).Err(); err != nil {
			t.Error(err)
		}
	})
	return l, ctx
}

// Redis 已完成 HGET，调用方尚未收到结果。在此处控制迟到、取消与换绑的交错。
type afterRouteRead func(context.Context) error

func (afterRouteRead) DialHook(next redis.DialHook) redis.DialHook { return next }

func (afterRouteRead) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h afterRouteRead) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "hget" && (err == nil || errors.Is(err, redis.Nil)) {
			if e := h(ctx); e != nil {
				return e
			}
		}
		return err
	}
}

// 等待方开始监听取消后再放行首次查询，确保冷读实际重叠。
type routeWaitContext struct {
	context.Context
	joined func()
}

func (c routeWaitContext) Done() <-chan struct{} {
	c.joined()
	return c.Context.Done()
}

func TestRouteNodeConcurrent(t *testing.T) {
	for _, tc := range []struct {
		name, prior, want string
		count             int32
		cancelFirst       bool
	}{
		{"命中", "a", "a", 1, false},
		{"空值", "", "", 1, false},
		{"首读者取消", "a", "a", 2, true},
		{"旧值迟到", "a", "b", 2, false},
		{"空值迟到", "", "b", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, ctx := testRouteLocator(t)
			bind := func(id string) {
				t.Helper()
				if err := l.BindNode(ctx, 42, "game", id); err != nil {
					t.Fatal(err)
				}
			}
			if tc.prior != "" {
				bind(tc.prior)
			}
			var reads atomic.Int32
			started, release := make(chan struct{}), make(chan struct{})
			l.client.AddHook(afterRouteRead(func(ctx context.Context) error {
				if reads.Add(1) == 1 {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}))
			wait := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-ctx.Done():
					t.Fatal("等待并发查询超时")
				}
			}
			var wg sync.WaitGroup
			t.Cleanup(wg.Wait)
			query := func(c context.Context, canceled bool) {
				id, err := l.RouteNode(c, 42, "game", nil)
				if canceled {
					if !errors.Is(err, context.Canceled) {
						t.Errorf("未收到取消，宿主 %q，错误 %v", id, err)
					}
				} else if err != nil || id != tc.want {
					t.Errorf("期望宿主 %q，收到 %q，错误 %v", tc.want, id, err)
				}
			}
			first, cancelFirst := context.WithCancel(ctx)
			defer cancelFirst()
			wg.Go(func() { query(first, tc.cancelFirst) })
			wait(started)
			joined := make(chan struct{}, 15)
			follow := func(c context.Context) context.Context {
				return routeWaitContext{c, sync.OnceFunc(func() { joined <- struct{}{} })}
			}
			one, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan struct{})
			wg.Go(func() {
				query(follow(one), true)
				close(done)
			})
			for range cap(joined) - 1 {
				wg.Go(func() { query(follow(ctx), false) })
			}
			for range cap(joined) {
				wait(joined)
			}
			cancel()
			wait(done) // 单独取消一位等待者，无需先放行首读。
			if tc.prior != tc.want {
				bind(tc.want)
				if tc.prior != "" {
					// 另一查询先取到新主，随后到达的旧值不得覆盖它。
					query(ctx, false)
				}
			}
			if tc.cancelFirst {
				cancelFirst()
			} else {
				close(release)
			}
			wg.Wait()
			count := tc.count
			if n := reads.Load(); n != count {
				t.Fatalf("16 路并发执行了 %d 次 HGET，期望 %d", n, count)
			}
			if tc.want == "" {
				count++ // 空结果只交给本次等待者。
			}
			if id, err := l.RouteNode(ctx, 42, "game", nil); id != tc.want || err != nil || reads.Load() != count {
				t.Fatalf("后续命中结果错误，宿主 %q，错误 %v，HGET %d", id, err, reads.Load())
			}
		})
	}
}

func TestRouteNodeChangeLimit(t *testing.T) {
	l, ctx := testRouteLocator(t)
	if err := l.BindNode(ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	reads := 0
	l.client.AddHook(afterRouteRead(func(context.Context) error {
		reads++
		if reads <= 2 {
			l.ObserveNode(&Event{Type: UnbindNode, UID: 42, InsName: "game", InsID: "a"})
		}
		return nil
	}))
	if id, err := l.RouteNode(ctx, 42, "game", nil); err == nil || id != "" || reads != 2 {
		t.Fatalf("连续失效时应有限返回，宿主 %q，错误 %v，HGET %d", id, err, reads)
	}
	if id, err := l.RouteNode(ctx, 42, "game", nil); err != nil || id != "a" || reads != 3 {
		t.Fatalf("连续失效后应重新读取，宿主 %q，错误 %v，HGET %d", id, err, reads)
	}
}
