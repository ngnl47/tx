package locator

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// 等 Redis 开始回包才断开本次读取，保证脚本已执行，重试仍由真实客户端负责。
type lostBindingReply struct {
	net.Conn
	armed *atomic.Bool
	cut   bool
}

func (c *lostBindingReply) Read(p []byte) (int, error) {
	if c.cut {
		return 0, io.EOF
	}
	n, err := c.Conn.Read(p)
	if n > 0 && c.armed.Swap(false) {
		c.cut = true
		return 0, io.EOF
	}
	return n, err
}

func TestBindNodeLostReply(t *testing.T) {
	for _, tc := range []struct {
		name    string
		retries int
	}{
		{"结果未知", -1},
		{"客户端重试", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observer, ctx := testRouteLocator(t)
			channel := observer.channel("node")
			sub := observer.client.Subscribe(ctx, channel)
			defer sub.Close()
			if _, err := sub.ReceiveTimeout(ctx, time.Second); err != nil {
				t.Fatal(err)
			}

			var armed atomic.Bool
			client := redis.NewClient(&redis.Options{
				Addr: testRedis(t), DB: 13, MaxRetries: tc.retries, PoolSize: 1,
				Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
					conn, err := new(net.Dialer).DialContext(ctx, network, addr)
					if err != nil {
						return nil, err
					}
					return &lostBindingReply{Conn: conn, armed: &armed}, nil
				},
			})
			defer client.Close()
			l := New(ctx, client, observer.prefix)
			defer l.Close()
			if err := bindFirst.Load(ctx, client).Err(); err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			owner, created, err := l.ClaimNode(ctx, 42, "game", "a")
			if armed.Load() {
				t.Fatal("未触发应答丢失")
			}
			if created {
				t.Fatal("首包已丢失，不能从重试返回的宿主推断本次新建")
			}
			if tc.retries < 0 {
				if !errors.Is(err, io.EOF) || owner != "" {
					t.Fatal("丢失应答后应返回未知结果", owner, err)
				}
			} else if err != nil || owner != "a" {
				t.Fatal("客户端重试未读到原宿主", owner, err)
			}
			id, err := observer.LocateNode(ctx, 42, "game")
			if err != nil || id != "a" {
				t.Fatal("丢失应答后绑定被撤销", id, err)
			}
			// 用独立订阅的顺序标记验证没有发布未经确认的新建事件。
			if err := observer.client.Publish(ctx, channel, "end").Err(); err != nil {
				t.Fatal(err)
			}
			msg, err := sub.ReceiveTimeout(ctx, time.Second)
			if m, ok := msg.(*redis.Message); err != nil || !ok || m.Payload != "end" {
				t.Fatal("出现未经确认的新建通知", msg, err)
			}
		})
	}
}
