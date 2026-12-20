package cluster

import (
	"context"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/redis/go-redis/v9"
)

// NodeReader 仅查询已存在的实体归属。独立工具无需连接注册中心或创建 Node。
type NodeReader interface {
	LocateNode(context.Context, int64, string) (string, error)
	Close() error
}

// NewNodeReader 借用已有的 Redis 客户端。关闭读取器不关闭调用方的连接。
func NewNodeReader(ctx context.Context, client *redis.Client, namespace string) NodeReader {
	return struct{ NodeReader }{locator.New(ctx, client, namespace)}
}
