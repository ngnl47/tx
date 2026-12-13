package location

import (
	"context"
	"fmt"
)

// Resolver 由装配方提供，按实体 ID 与目标服务解析实际宿主。是否可以建立首次归属由装配方决定。
type Resolver func(ctx context.Context, uid int64, service string) (string, error)

// ResolveError 表示本次调用在确定目标宿主前失败，尚未发送业务请求。
// 调用方可以用 errors.As 区分定位与传输阶段，再用 errors.Is 判断原始原因。
type ResolveError struct {
	Service string
	UID     int64
	Err     error
}

func (e *ResolveError) Error() string {
	return fmt.Sprintf("actor location: %s/%d: %v", e.Service, e.UID, e.Err)
}

func (e *ResolveError) Unwrap() error { return e.Err }
