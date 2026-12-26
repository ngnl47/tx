package location

import (
	"context"
	"fmt"
)

// Resolver 由装配方提供，按实体 ID 与目标服务解析实际宿主。是否可以建立首次归属由装配方决定。
type Resolver func(ctx context.Context, uid int64, service string) (string, error)

// ResolveError 表示实体定位或目标端点借用失败，本次业务请求尚未发送。
// 实体绑定仍可能已经生效。使用 errors.Is 追溯原始原因。
type ResolveError struct {
	Service string
	UID     int64
	Err     error
}

func (e *ResolveError) Error() string {
	return fmt.Sprintf("actor location: %s/%d: %v", e.Service, e.UID, e.Err)
}

func (e *ResolveError) Unwrap() error { return e.Err }
