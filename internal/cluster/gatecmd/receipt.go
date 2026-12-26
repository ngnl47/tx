// Package gatecmd 定义跨实例 Gate 确认命令。单向投递不经过这里。
package gatecmd

import (
	"context"

	"github.com/ngnl47/tx/internal/transport"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:generate ../../../cmd/protoc/run.sh gatecmd

// Failure 将接纳数随失败状态交付。gRPC 返回非空错误时不会再交付普通响应。
// 组合错误可能含有部分接纳，只有原样返回的会话缺失才有明确的零接纳语义。
func Failure(n int64, err error) error {
	if err == nil {
		return nil
	}
	code, reason := codes.FailedPrecondition, "gate: command failed"
	missing := n == 0 && err == transport.ErrNotFoundSession
	if missing {
		code, reason = codes.NotFound, "gate: session not found"
	}
	st, encodeErr := status.New(code, reason).WithDetails(&Receipt{Accepted: n, SessionMissing: missing})
	if encodeErr != nil {
		return status.Error(codes.Internal, "gate: cannot encode receipt")
	}
	return st.Err()
}

// Result 只接受 Gate 自己的确认。裸 NotFound、断链和超时均不能授权重投。
func Result(reply *Receipt, err error) (int64, error) {
	if err == nil {
		return reply.GetAccepted(), nil
	}
	st := status.Convert(err)
	switch st.Code() {
	case codes.DeadlineExceeded:
		return 0, context.DeadlineExceeded
	case codes.Canceled:
		return 0, context.Canceled
	case codes.NotFound, codes.FailedPrecondition:
		for _, detail := range st.Details() {
			if r, ok := detail.(*Receipt); ok {
				if st.Code() == codes.NotFound && r.SessionMissing && r.Accepted == 0 {
					return 0, transport.ErrNotFoundSession
				}
				return r.Accepted, transport.ErrUnknownError
			}
		}
	}
	return 0, err
}
