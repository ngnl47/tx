package goredis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"

	redis "github.com/redis/go-redis/v9"

	"github.com/ngnl47/tx/storage"
	txredis "github.com/ngnl47/tx/storage/redis"
)

var errRedisClientNotConfigured = errors.New("redis client is not configured")

// Client 将 go-redis 的通用命令接口适配为 tx Redis runtime 使用的最小接口。
type Client struct {
	client redis.Cmdable
}

func NewClient(client redis.Cmdable) Client {
	return Client{client: client}
}

// PrepareScript 复用脚本摘要。只有 NOSCRIPT 能证明脚本未执行，允许回退到 EVAL。
// go-redis 构造时会归一化选项。集群还要禁止在读响应失败时换节点重发。
func (c Client) PrepareScript(source string) (txredis.ScriptRunner, error) {
	var driver redis.Scripter
	switch client := c.client.(type) {
	case *redis.Client:
		if client.Options().MaxRetries != 0 {
			return nil, errors.New("redis: single-attempt writes require MaxRetries=-1")
		}
		driver = client
	case *redis.ClusterClient:
		opt := client.Options()
		if opt.MaxRetries != -1 || opt.MaxRedirects != 0 {
			return nil, errors.New("redis: single-attempt cluster writes require MaxRetries=-1 and MaxRedirects=-1")
		}
		driver = client
	default:
		return nil, errors.New("redis: cannot verify retry settings for this client")
	}
	script := redis.NewScript(source)
	return func(ctx context.Context, keys []string, args ...any) (string, error) {
		value, err := script.Run(ctx, driver, keys, args...).Result()
		if err != nil {
			return "", redisBackendError(ctx, "script", err)
		}
		return decodeEvalResult(value)
	}, nil
}

// Commands 返回共享客户端的原生命令接口，不转移连接生命周期。
func (c Client) Commands() redis.Cmdable { return commands{c.client} }

// commands 隐藏底层连接的关闭和配置入口，保留原生命令及返回类型。
type commands struct{ redis.Cmdable }

func (c Client) Get(ctx context.Context, key string) (string, bool, error) {
	if c.client == nil {
		return "", false, errRedisClientNotConfigured
	}
	value, err := c.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", false, nil
	}
	if err != nil {
		return "", false, redisBackendError(ctx, "get", err)
	}
	return value, true, nil
}

func (c Client) Set(ctx context.Context, key string, value string) error {
	if c.client == nil {
		return errRedisClientNotConfigured
	}
	return redisBackendError(ctx, "set", c.client.Set(ctx, key, value, 0).Err())
}

func (c Client) SetWithTTL(ctx context.Context, key string, value string, ttl time.Duration) error {
	if c.client == nil {
		return errRedisClientNotConfigured
	}
	return redisBackendError(ctx, "set with ttl", c.client.Set(ctx, key, value, ttl).Err())
}

func (c Client) Eval(ctx context.Context, script string, keys []string, args ...any) (string, error) {
	if c.client == nil {
		return "", errRedisClientNotConfigured
	}
	value, err := c.client.Eval(ctx, script, keys, args...).Result()
	if err != nil {
		return "", redisBackendError(ctx, "eval", err)
	}
	return decodeEvalResult(value)
}

func (c Client) EvalBatch(ctx context.Context, calls []txredis.ScriptCall) ([]string, error) {
	if c.client == nil {
		return nil, errRedisClientNotConfigured
	}
	commands := make([]*redis.Cmd, len(calls))
	_, err := c.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for index, call := range calls {
			commands[index] = pipe.Eval(ctx, call.Script, call.Keys, call.Args...)
		}
		return nil
	})
	if err != nil {
		return nil, redisBackendError(ctx, "eval batch", err)
	}
	results := make([]string, len(commands))
	for index, command := range commands {
		value, err := command.Result()
		if err != nil {
			return nil, redisBackendError(ctx, "eval batch", err)
		}
		results[index], err = decodeEvalResult(value)
		if err != nil {
			return nil, fmt.Errorf("redis eval batch call %d: %w", index, err)
		}
	}
	return results, nil
}

func decodeEvalResult(value any) (string, error) {
	switch value := value.(type) {
	case string:
		return value, nil
	case int64:
		return strconv.FormatInt(value, 10), nil
	default:
		return "", fmt.Errorf("redis eval returned %T", value)
	}
}

func (c Client) MGet(ctx context.Context, keys ...string) ([]string, error) {
	if c.client == nil {
		return nil, errRedisClientNotConfigured
	}
	values, err := c.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, redisBackendError(ctx, "mget", err)
	}
	out := make([]string, len(values))
	for i, value := range values {
		if value == nil {
			continue
		}
		text, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("redis mget key %s returned %T", keys[i], value)
		}
		out[i] = text
	}
	return out, nil
}

func redisBackendError(ctx context.Context, operation string, err error) error {
	if err == nil {
		return err
	}
	var serverErr redis.Error
	if errors.As(err, &serverErr) {
		return err
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, redis.ErrClosed) ||
		errors.Is(err, redis.ErrPoolExhausted) ||
		errors.Is(err, redis.ErrPoolTimeout) {
		return storage.NewBackendError(storage.BackendRedis, operation, err)
	}
	var networkErr net.Error
	if errors.As(err, &networkErr) {
		// go-redis 将调用期限设到连接上，套接字可能先于 ctx.Done 返回超时。
		if errors.Is(err, os.ErrDeadlineExceeded) {
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				return fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
			}
		}
		return storage.NewBackendError(storage.BackendRedis, operation, err)
	}
	return err
}
