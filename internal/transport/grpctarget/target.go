// Package grpctarget 在 gRPC 调用中传递预期的目标实例，防止同址重连时误投。
package grpctarget

import (
	"context"

	"google.golang.org/grpc/metadata"
)

// 实例 ID 按原始字节传递，不限制为 ASCII。
const key = "tx-target-instance-bin"

// WithInstance 将拨号时选定的实例附到本次调用，保留已有的追踪等元数据。
func WithInstance(ctx context.Context, id string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, key, id)
}

// Matches 要求且只允许一个与本实例匹配的目标身份。
func Matches(ctx context.Context, id string) bool {
	target := metadata.ValueFromIncomingContext(ctx, key)
	return len(target) == 1 && target[0] == id
}
