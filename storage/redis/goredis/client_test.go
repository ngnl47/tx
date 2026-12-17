package goredis

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	redis "github.com/redis/go-redis/v9"

	"github.com/ngnl47/tx/storage"
	txredis "github.com/ngnl47/tx/storage/redis"
)

type testRedisHook struct {
	process  func(redis.Cmder) error
	pipeline func([]redis.Cmder) error
}

func (hook testRedisHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (hook testRedisHook) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		return hook.process(cmd)
	}
}

func (hook testRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	if hook.pipeline != nil {
		return func(_ context.Context, commands []redis.Cmder) error {
			return hook.pipeline(commands)
		}
	}
	return next
}

func TestCommandsBorrowClientWithoutLifecycle(t *testing.T) {
	raw := redis.NewClient(&redis.Options{Addr: "unused"})
	t.Cleanup(func() { _ = raw.Close() })
	raw.AddHook(testRedisHook{process: func(command redis.Cmder) error {
		command.(*redis.StringCmd).SetVal("玩家")
		return nil
	}})
	client := NewClient(raw)
	commands := client.Commands()
	if _, ok := commands.(interface{ Close() error }); ok {
		t.Fatal("命令入口暴露共享连接 Close")
	}
	if _, ok := commands.(interface{ AddHook(redis.Hook) }); ok {
		t.Fatal("命令入口暴露共享连接配置")
	}
	if commands != client.Commands() {
		t.Fatal("重复借用未保留同一命令视图")
	}
	if value, err := commands.Get(t.Context(), "role:1001").Result(); err != nil || value != "玩家" {
		t.Fatalf("原生命令转发: %q, %v", value, err)
	}
}

func TestPrepareScriptRejectsImplicitRetries(t *testing.T) {
	for _, client := range []redis.UniversalClient{
		redis.NewClient(&redis.Options{Addr: "unused"}),
		redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"unused"}}),
	} {
		if _, err := NewClient(client).PrepareScript("return 1"); err == nil {
			t.Errorf("%T 仍可自动重投", client)
		}
		_ = client.Close()
	}
	raw := redis.NewClient(&redis.Options{Addr: "unused", MaxRetries: -1})
	t.Cleanup(func() { _ = raw.Close() })
	var calls []string
	raw.AddHook(testRedisHook{process: func(cmd redis.Cmder) error {
		calls = append(calls, cmd.Name())
		return io.ErrUnexpectedEOF
	}})
	run, err := NewClient(raw).PrepareScript("return 1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = run(t.Context(), []string{"key"}); !errors.Is(err, io.ErrUnexpectedEOF) || strings.Join(calls, ",") != "evalsha" {
		t.Fatalf("丢失响应后出现额外请求 %v %v", calls, err)
	}
}

func TestClientClassifiesDriverErrorsButNotResultDecoding(t *testing.T) {
	transportErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	raw := redis.NewClient(&redis.Options{Addr: "unused"})
	raw.AddHook(testRedisHook{process: func(redis.Cmder) error { return transportErr }})

	_, err := NewClient(raw).Eval(context.Background(), "return 'ok'", nil)
	if !errors.Is(err, transportErr) {
		t.Fatalf("Eval error = %v, want transport error", err)
	}
	if backend, ok := storage.BackendFromError(err); !ok || backend != storage.BackendRedis {
		t.Fatalf("BackendFromError = %v, %t, want redis, true", backend, ok)
	}

	raw = redis.NewClient(&redis.Options{Addr: "unused"})
	raw.AddHook(testRedisHook{process: func(redis.Cmder) error { return redis.ErrCrossSlot }})
	_, err = NewClient(raw).Eval(context.Background(), "return 'ok'", nil)
	if !errors.Is(err, redis.ErrCrossSlot) {
		t.Fatalf("Eval error = %v, want Redis semantic error", err)
	}
	if _, ok := storage.BackendFromError(err); ok {
		t.Fatalf("BackendFromError classified Redis semantic error: %v", err)
	}

	raw = redis.NewClient(&redis.Options{Addr: "unused"})
	raw.AddHook(testRedisHook{process: func(cmd redis.Cmder) error {
		cmd.(*redis.Cmd).SetVal(true)
		return nil
	}})
	_, err = NewClient(raw).Eval(context.Background(), "return true", nil)
	if err == nil || !strings.Contains(err.Error(), "returned bool") {
		t.Fatalf("Eval error = %v, want result decoding error", err)
	}
	if _, ok := storage.BackendFromError(err); ok {
		t.Fatalf("BackendFromError classified result decoding error: %v", err)
	}
}

func TestClientDoesNotClassifyCallerContextError(t *testing.T) {
	raw := redis.NewClient(&redis.Options{Addr: "unused"})
	raw.AddHook(testRedisHook{process: func(redis.Cmder) error { return context.DeadlineExceeded }})

	_, err := NewClient(raw).Eval(context.Background(), "return 'ok'", nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Eval error = %v, want context.DeadlineExceeded", err)
	}
	if backend, ok := storage.BackendFromError(err); ok {
		t.Fatalf("BackendFromError = %v, true, want unclassified caller context error", backend)
	}
}

func TestRedisSocketDeadlineHealth(t *testing.T) {
	timeout := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	raw := redis.NewClient(&redis.Options{Addr: "unused", MaxRetries: -1})
	t.Cleanup(func() { _ = raw.Close() })
	raw.AddHook(testRedisHook{process: func(redis.Cmder) error { return timeout }})
	run, err := NewClient(raw).PrepareScript("return 1")
	if err != nil {
		t.Fatal(err)
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	_, err = run(expired, nil)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, timeout) {
		t.Fatalf("应保留请求期限及底层超时原因，得到 %v", err)
	}
	if _, ok := storage.BackendFromError(err); ok {
		t.Fatalf("单次请求超时被判为全局后端故障 %v", err)
	}
	_, err = run(t.Context(), nil)
	if backend, ok := storage.BackendFromError(err); !ok || backend != storage.BackendRedis {
		t.Fatalf("调用仍有效时的网络超时应计入 Redis 故障 %v", err)
	}
}

func TestClientReturnsErrorWhenRedisClientMissing(t *testing.T) {
	client := NewClient(nil)

	if _, _, err := client.Get(context.Background(), "role:{1001}"); err == nil || !strings.Contains(err.Error(), "redis client is not configured") {
		t.Fatalf("Get error = %v, want missing client error", err)
	}
	if err := client.Set(context.Background(), "role:{1001}", "{}"); err == nil || !strings.Contains(err.Error(), "redis client is not configured") {
		t.Fatalf("Set error = %v, want missing client error", err)
	}
	if _, err := client.Eval(context.Background(), "return 'ok'", nil); err == nil || !strings.Contains(err.Error(), "redis client is not configured") {
		t.Fatalf("Eval error = %v, want missing client error", err)
	}
	if _, err := client.EvalBatch(context.Background(), []txredis.ScriptCall{{Script: "return 'ok'"}}); err == nil || !strings.Contains(err.Error(), "redis client is not configured") {
		t.Fatalf("EvalBatch error = %v, want missing client error", err)
	}
	if _, err := client.MGet(context.Background(), "role:{1001}"); err == nil || !strings.Contains(err.Error(), "redis client is not configured") {
		t.Fatalf("MGet error = %v, want missing client error", err)
	}
}

func TestClientEvalBatchUsesOnePipelineAndDecodesEveryResult(t *testing.T) {
	raw := redis.NewClient(&redis.Options{Addr: "unused"})
	pipelines := 0
	raw.AddHook(testRedisHook{pipeline: func(commands []redis.Cmder) error {
		pipelines++
		for index, command := range commands {
			command.(*redis.Cmd).SetVal([]any{"one", int64(2)}[index])
		}
		return nil
	}})

	results, err := NewClient(raw).EvalBatch(context.Background(), []txredis.ScriptCall{
		{Script: "return 'one'", Keys: []string{"slot:{1}"}},
		{Script: "return 2", Keys: []string{"slot:{2}"}},
	})
	if err != nil {
		t.Fatalf("EvalBatch returned error: %v", err)
	}
	if pipelines != 1 {
		t.Fatalf("pipeline calls = %d, want 1", pipelines)
	}
	if len(results) != 2 || results[0] != "one" || results[1] != "2" {
		t.Fatalf("EvalBatch results = %#v, want [one 2]", results)
	}
}
