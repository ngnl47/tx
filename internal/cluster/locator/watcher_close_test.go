package locator

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestLocatorWatchClose(t *testing.T) {
	for _, mode := range []string{"locator", "last-watcher", "after-reconnect", "parent"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			name := "locator-watch-close-" + rand.Text()
			client := redis.NewClient(&redis.Options{Addr: testRedis(t), DB: 13, ClientName: name})
			t.Cleanup(func() { _ = client.Close() })
			parent, stop := context.WithCancel(ctx)
			defer stop()
			l := New(parent, client, name)
			t.Cleanup(func() { _ = l.Close() })
			setup, finish := context.WithCancel(ctx)
			w, err := l.Watch(setup, "node")
			finish()
			if err != nil {
				t.Fatal(err)
			}
			// 等待服务端确认订阅存在，关闭不能依赖下一条业务消息唤醒 Receive。
			id := waitWatchSubscription(t, ctx, client, name, "")
			if mode == "after-reconnect" {
				// 只中断本用例的连接，验证替换订阅后仍然能取消阻塞读取。
				if err := client.Do(ctx, "CLIENT", "KILL", "ID", id).Err(); err != nil {
					t.Fatal(err)
				}
				waitWatchSubscription(t, ctx, client, name, id)
			}

			closeWatch := l.Close
			switch mode {
			case "parent":
				// 父任务取消也应独立唤醒 Redis 读取，不依赖随后由宿主发起的 Close。
				closeWatch = func() error {
					stop()
					<-w.group.done
					return nil
				}
			case "last-watcher":
				other, err := l.Watch(ctx, "node")
				if err != nil {
					t.Fatal(err)
				}
				// 同一事件已在两个观察者的队列中。停止其中一个不能让它继续交付积压。
				pending := &Event{Type: BindNode, UID: 42}
				w.group.notify(pending)
				if err := w.Stop(); err != nil {
					t.Fatal(err)
				}
				// 停止和积压同时可读，反复读取不能因 select 任一分支获选而改变结果。
				for range 64 {
					if batch, err := w.Next(); !errors.Is(err, ErrWatcherStopped) {
						t.Fatalf("停止后仍交付积压事件: %v, %v", batch, err)
					}
				}
				if batch, err := other.Next(); err != nil || len(batch) != 1 || batch[0] != pending {
					t.Fatal("同组观察者未取得积压事件", batch, err)
				}
				// 同组仍有观察方时，订阅应保持原连接。
				if got := waitWatchSubscription(t, ctx, client, name, ""); got != id {
					t.Fatalf("首个 Watch 停止后共享订阅被替换: %s -> %s", id, got)
				}
				w = other
				closeWatch = w.Stop
			}
			blocked := make(chan error, 1)
			go func() { _, e := w.Next(); blocked <- e }()
			done := make(chan error, 1)
			go func() { done <- closeWatch() }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("关闭仍等待无消息的 Redis 订阅读取")
			}
			select {
			case <-w.group.done:
			default:
				t.Fatal("关闭返回时订阅任务仍未结束")
			}
			select {
			case e := <-blocked:
				if !errors.Is(e, ErrWatcherStopped) {
					t.Fatal(e)
				}
			case <-time.After(time.Second):
				t.Fatal("Next 未退出")
			}
			if err := client.Ping(ctx).Err(); err != nil {
				t.Fatal("关闭影响共享客户端", err)
			}
			if _, err := w.Next(); !errors.Is(err, ErrWatcherStopped) {
				t.Fatalf("关闭后 Next 未返回停止: %v", err)
			}
			if mode == "last-watcher" {
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// waitWatchSubscription 只查当前用例命名的 PubSub 连接，不影响其他 Redis 使用方。
func waitWatchSubscription(t *testing.T, ctx context.Context, client *redis.Client, name, previous string) string {
	t.Helper()
	for {
		list, err := client.Do(ctx, "CLIENT", "LIST", "TYPE", "PUBSUB").Text()
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(list, "\n") {
			var id, clientName string
			for _, field := range strings.Fields(line) {
				key, value, _ := strings.Cut(field, "=")
				switch key {
				case "id":
					id = value
				case "name":
					clientName = value
				}
			}
			if clientName == name && id != previous {
				return id
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("未找到期望的 Redis 订阅连接", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}
