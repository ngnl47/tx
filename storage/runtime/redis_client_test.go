package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	storageconfig "github.com/ngnl47/tx/storage/config"
	redis "github.com/redis/go-redis/v9"
)

func TestRedisConfigBeforeConnect(t *testing.T) {
	cfg := storageconfig.NewRedisConfig(map[string]string{
		"main": "redis://127.0.0.1:0",
		"rank": "redis://user:example-secret@localhost:bad-port",
	})
	rt := New(t.Context())
	err := rt.StartRedis(t.Context(), cfg)
	if err == nil || !strings.Contains(err.Error(), "rank") || strings.Contains(err.Error(), "example-secret") {
		t.Fatalf("应在建连前报告错误的存储名且不打印 URI，得到 %v", err)
	}
}

// 验收业务原生命令、共享连接及运行时关闭的公共契约，只清理本次创建的 Key。
func TestRedisClientNativeCommands(t *testing.T) {
	uri := os.Getenv("TX_REDIS_URI")
	if uri == "" {
		t.Skip("设置 TX_REDIS_URI 后执行真实 Redis 命令验收")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	runtime := New(ctx)
	if err := runtime.StartRedis(ctx, storageconfig.NewRedisConfig(map[string]string{"main": uri, "rank": uri})); err != nil {
		t.Fatal(err)
	}
	defer runtime.CloseRedis()
	client, err := runtime.RedisClient("rank")
	if err != nil {
		t.Fatal(err)
	}
	main, err := runtime.RedisClient("main")
	if err != nil || main != client {
		t.Fatalf("同 URI 应复用客户端: %v", err)
	}
	if _, err := runtime.RedisClient("missing"); err == nil {
		t.Fatal("未知名称应返回错误")
	}
	key := fmt.Sprintf("tx-native-client:%d", time.Now().UnixNano())
	// 空列表不会提前返回。命令自身到期会返回 redis.Nil，调用期限应先中止读取。
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = client.BLPop(short, 2*time.Second, key).Err()
	stop()
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("Redis 读取未遵守调用期限: %v", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		// 正常路径在关闭前清理；失败路径也不留下测试数据。
		if err := client.Del(cleanup, key).Err(); err != nil && !errors.Is(err, redis.ErrClosed) {
			t.Error(err)
		}
	}()
	if err := client.HGet(ctx, key, "name").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("redis.Nil 未保留: %v", err)
	}
	var name *redis.StringCmd
	_, err = client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, key, "name", "玩家")
		name = pipe.HGet(ctx, key, "name")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if value, err := name.Result(); err != nil || value != "玩家" {
		t.Fatalf("pipeline: %q, %v", value, err)
	}
	result, err := client.Eval(ctx, `return {1, "ok"}`, nil).Result()
	if err != nil || !reflect.DeepEqual(result, []interface{}{int64(1), "ok"}) {
		t.Fatalf("Lua 数组: %#v, %v", result, err)
	}
	if err := client.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	if err := runtime.CloseRedis(); err != nil {
		t.Fatal(err)
	}
	if err := client.Ping(ctx).Err(); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("借用接口应随运行时关闭: %v", err)
	}
}
