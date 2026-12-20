package locator

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestBindNodeIfAbsent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	prefix := "due-bind-probe-" + rand.Text()
	client := redis.NewClient(&redis.Options{Addr: testRedis(t), DB: 13})
	t.Cleanup(func() { _ = client.Close() })
	key := fmt.Sprintf("%s:locate:user:99:node", prefix)
	t.Cleanup(func() {
		if err := client.Del(context.Background(), key).Err(); err != nil {
			t.Error(err)
		}
	})
	// 独立订阅作为顺序证据，末尾的有效解绑标记此前发布已读完。
	sub := client.Subscribe(ctx, fmt.Sprintf("%s:locate:db:13:cluster:node:event", prefix))
	defer sub.Close()
	if _, err := sub.ReceiveTimeout(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	const callers = 16
	start := make(chan struct{})
	results := make(chan string, callers)
	var wg sync.WaitGroup
	for i := range callers {
		// 各调用方独立 Locator；只有 Redis 用户绑定是共享状态。
		l := New(ctx, client, prefix)
		t.Cleanup(func() { _ = l.Close() })
		wg.Go(func() {
			<-start
			owner, err := l.BindNodeIfAbsent(ctx, 99, "game", fmt.Sprintf("game-%d", i%2))
			if err != nil {
				t.Error(err)
			}
			results <- owner
		})
	}
	close(start)
	wg.Wait()
	close(results)
	owner, err := client.HGet(ctx, key, "game").Result()
	if err != nil {
		t.Fatal(err)
	}
	for got := range results {
		if got != owner || got == "" {
			t.Fatalf("首次竞争返回不同宿主: got=%q owner=%q", got, owner)
		}
	}
	l := New(ctx, client, prefix)
	defer l.Close()
	got, err := l.LocateNode(ctx, 99, "game")
	if err != nil || got != owner {
		t.Fatalf("原生 LocateNode 未读到胜出绑定: %q %v", got, err)
	}
	// 新方法不能改变已有 BindNode 的显式覆盖契约。
	if err := l.BindNode(ctx, 99, "game", "replacement"); err != nil {
		t.Fatal(err)
	}
	if err = l.UnbindNode(ctx, 99, "game", owner); err != nil {
		t.Fatal(err)
	}
	got, err = l.BindNodeIfAbsent(ctx, 99, "game", "loser")
	if err != nil || got != "replacement" {
		t.Fatalf("已有绑定被覆盖: %q %v", got, err)
	}
	if err := l.UnbindNode(ctx, 99, "game", "replacement"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		typ EventType
		id  string
	}{{BindNode, owner}, {BindNode, "replacement"}, {UnbindNode, "replacement"}} {
		raw, err := sub.ReceiveTimeout(ctx, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		msg, ok := raw.(*redis.Message)
		if !ok {
			t.Fatalf("收到非位置事件 %T", raw)
		}
		var e Event
		if err = json.Unmarshal([]byte(msg.Payload), &e); err != nil || e.Type != want.typ || e.InsID != want.id || e.UID != 99 || e.InsName != "game" {
			t.Fatalf("通知 %+v，预期 %+v，错误 %v", e, want, err)
		}
	}
}
