package location

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// RedisExits 在独立前缀保存无 TTL 的退出确认；借用 Redis，不关闭客户端。
// Redis 持久化配置与灾备属于部署契约，不能将 Set 返回解释为多 GD 原子提交。
type RedisExits struct {
	client redis.Cmdable
	prefix string
}

// NewRedisExits 的 prefix 由共享 CMod 配置，必须与其他应用及 Locator 键隔离。
func NewRedisExits(client redis.Cmdable, prefix string) *RedisExits {
	if client == nil || prefix == "" {
		panic("actor location: Redis client and isolated exit prefix are required")
	}
	return &RedisExits{client: client, prefix: prefix}
}

// Confirm 幂等登记正常退出；错误可能表示结果未知，不能据此重新开放准入。
func (r *RedisExits) Confirm(ctx context.Context, nid string) error {
	return r.client.Set(ctx, r.prefix+nid, "1", 0).Err()
}

// Confirmed 查询正常退出事实；不存在或读取失败均不能授权改派。
func (r *RedisExits) Confirmed(ctx context.Context, nid string) (bool, error) {
	n, err := r.client.Exists(ctx, r.prefix+nid).Result()
	return n == 1, err
}
