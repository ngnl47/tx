package location

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// 使用另一条连接读取真实退出记录，不以本进程状态代替持久确认。
func TestRedisExits(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	addr := os.Getenv("TX_LOCATOR_TEST_REDIS")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	client := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	defer client.Close()
	prefix := "tx:n2-exits:" + rand.Text() + ":"
	exits := NewRedisExits(client, prefix)
	const nid = "completed-node"
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := client.Del(cleanup, prefix+nid).Err(); err != nil {
			t.Error(err)
		}
	}()
	if ok, err := exits.Confirmed(ctx, nid); err != nil || ok {
		t.Fatalf("无记录: %v %v", ok, err)
	}
	for range 2 {
		if err := exits.Confirm(ctx, nid); err != nil {
			t.Fatal(err)
		}
	}
	other := redis.NewClient(client.Options())
	defer other.Close()
	if ok, err := NewRedisExits(other, prefix).Confirmed(ctx, nid); err != nil || !ok {
		t.Fatalf("跨连接读取: %v %v", ok, err)
	}
	if ttl, err := client.TTL(ctx, prefix+nid).Result(); err != nil || ttl != -time.Nanosecond {
		t.Fatalf("退出记录不应过期: %v %v", ttl, err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if ok, err := exits.Confirmed(canceled, nid); err == nil || ok {
		t.Fatalf("读取失败不能授权接管: %v %v", ok, err)
	}
	if err := exits.Confirm(canceled, nid); err == nil {
		t.Fatal("写入失败未返回")
	}
}
