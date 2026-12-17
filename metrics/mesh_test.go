package metrics

import (
	"context"
	"testing"

	"google.golang.org/grpc"
)

// 不同宿主借用同一进程的注册表，成功和失败共享直方图，完成次数按状态拆开。
func TestMeshUnaryInterceptorsShareDistributions(t *testing.T) {
	before := metricValues(t)
	for _, result := range []error{nil, context.Canceled} {
		client, server := MeshUnaryInterceptors()
		err := client(t.Context(), "/test.Mesh/Inspect", nil, nil, nil,
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				_, err := server(ctx, req, &grpc.UnaryServerInfo{FullMethod: method},
					func(context.Context, any) (any, error) { return nil, result })
				return err
			})
		if err != result {
			t.Fatalf("拦截器改变了调用结果 %v，期望 %v", err, result)
		}
	}
	after := metricValues(t)
	const labels = `grpc_method="Inspect",grpc_service="test.Mesh",grpc_type="unary"`
	for _, side := range []string{"client", "server"} {
		for suffix, want := range map[string]float64{
			"started_total{" + labels + "}":                      2,
			`handled_total{grpc_code="OK",` + labels + "}":       1,
			`handled_total{grpc_code="Canceled",` + labels + "}": 1,
			"handling_seconds_count{" + labels + "}":             2,
			"handling_seconds_bucket{" + labels + `,le="+Inf"}`:  2,
		} {
			name := "grpc_" + side + "_" + suffix
			if got := after[name] - before[name]; got != want {
				t.Errorf("%s 增量 %v，期望 %v", name, got, want)
			}
		}
	}
}
