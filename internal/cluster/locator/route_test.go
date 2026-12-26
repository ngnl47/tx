package locator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// 并发首次绑定的输家也会读到获胜者。相同结果不应让有效的在途查询反复失效。
func TestRouteNodeObservedWinner(t *testing.T) {
	l, ctx := testRouteLocator(t)
	if err := l.BindNode(ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	reads := 0
	l.client.AddHook(afterRouteRead(func(ctx context.Context) error {
		reads++
		if reads == 1 {
			// 第一次 HGET 读到旧值，本地只有竞争失败返回的获胜者能证明已经换主。
			if err := l.client.HSet(ctx, fmt.Sprintf(userNodeKey, l.prefix, 42), "game", "b").Err(); err != nil {
				return err
			}
		}
		if id, err := l.BindNodeIfAbsent(ctx, 42, "game", "c"); err != nil || id != "b" {
			t.Fatal(id, err)
		}
		return nil
	}))
	if got, err := l.RouteNode(ctx, 42, "game", nil); got != "b" || err != nil || reads != 2 {
		t.Fatalf("归属 %q，错误 %v，HGET %d 次", got, err, reads)
	}
}

// 多方并发接管时，确认 B 获胜和清理旧主 A 可以交错，两种结果都不否定 B。
func TestRouteNodeLateUnbind(t *testing.T) {
	l, ctx := testRouteLocator(t)
	if err := l.BindNode(ctx, 42, "game", "b"); err != nil {
		t.Fatal(err)
	}
	reads := 0
	l.client.AddHook(afterRouteRead(func(ctx context.Context) error {
		reads++
		if err := l.UnbindNode(ctx, 42, "game", "a"); err != nil {
			return err
		}
		if id, err := l.BindNodeIfAbsent(ctx, 42, "game", "c"); err != nil || id != "b" {
			t.Fatal(id, err)
		}
		return l.UnbindNode(ctx, 42, "game", "a")
	}))
	if id, err := l.RouteNode(ctx, 42, "game", nil); err != nil || id != "b" || reads != 1 {
		t.Fatalf("迟到解绑影响新主 %q，错误 %v，HGET %d 次", id, err, reads)
	}
}

type routeClock struct{ nanos atomic.Int64 }

func (c *routeClock) NowNano() int64                    { return c.nanos.Load() }
func (*routeClock) Tick(time.Duration) <-chan time.Time { return nil }

func TestRouteNodeExpiry(t *testing.T) {
	l, ctx := testRouteLocator(t)
	clock := new(routeClock)
	clock.nanos.Store(time.Now().UnixNano())
	cache := newNodeRoutes(8, clock)
	l.routes.Store(cache)
	key := fmt.Sprintf(userNodeKey, l.prefix, 42)
	write := func(id string) {
		t.Helper()
		// 直接更新 Redis，模拟漏收变更。
		if err := l.client.HSet(ctx, key, "game", id).Err(); err != nil {
			t.Fatal(err)
		}
	}
	reads := 0
	l.client.AddHook(afterRouteRead(func(context.Context) error {
		reads++
		return nil
	}))
	check := func(want string, count int, available func(string) bool) {
		t.Helper()
		if got, err := l.RouteNode(ctx, 42, "game", available); err != nil || got != want || reads != count {
			t.Fatalf("归属 %q，错误 %v，HGET %d 次，期望 %q / %d", got, err, reads, want, count)
		}
	}
	write("a")
	check("a", 1, nil)
	write("b")
	clock.nanos.Add(int64(routeTTL - time.Millisecond))
	l.ObserveNode(&Event{Type: BindNode, UID: 42, InsName: "game", InsID: "a"})
	l.ObserveNode(&Event{Type: UnbindNode, UID: 42, InsName: "game", InsID: "old"})
	check("a", 1, nil)
	if id, err := l.LocateNode(ctx, 42, "game"); err != nil || id != "b" {
		t.Fatal("权威查询被路由缓存遮蔽", id, err)
	}
	clock.nanos.Add(int64(2 * time.Millisecond))
	check("b", 3, nil)

	available := func(id string) bool { return id == "c" }
	check("b", 4, available)
	write("c")
	clock.nanos.Add(int64(missingEndpointTTL - time.Millisecond))
	check("b", 4, available)
	clock.nanos.Add(int64(2 * time.Millisecond))
	check("c", 5, available)
	t.Logf("漏收换绑通知时，旧端点缺席后的重查间隔为 %v（模拟时钟）", missingEndpointTTL)
}

func TestRouteNodeDemandAndCapacity(t *testing.T) {
	l, ctx := testRouteLocator(t)
	cache := newNodeRoutes(8, nil)
	l.routes.Store(cache)
	for uid := range int64(1000) {
		l.ObserveNode(&Event{Type: BindNode, UID: uid, InsName: "game", InsID: "a"})
	}
	if cache.entries.EstimatedSize() != 0 {
		t.Fatal("未访问的实体被通知写入缓存")
	}
	for i := range 64 {
		name := fmt.Sprint(i)
		if err := l.BindNode(ctx, 42, name, name); err != nil {
			t.Fatal(err)
		}
		if id, err := l.RouteNode(ctx, 42, name, nil); err != nil || id != name {
			t.Fatal("相同 UID 不同服务的归属混用", id, err)
		}
	}
	cache.entries.CleanUp()
	if got := cache.entries.EstimatedSize(); got > 8 {
		t.Fatal("缓存清理后仍然超限", got)
	}
}
