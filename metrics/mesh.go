package metrics

import (
	"sync"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"google.golang.org/grpc"
)

// MeshUnaryInterceptors 为同进程的 Mesh 共用一组客户端和服务端指标。
// 首次装配时才注册，停用统计的宿主直接省略两个拦截器。
func MeshUnaryInterceptors() (grpc.UnaryClientInterceptor, grpc.UnaryServerInterceptor) {
	return meshUnary()
}

var meshUnary = sync.OnceValues(func() (grpc.UnaryClientInterceptor, grpc.UnaryServerInterceptor) {
	// 沿用下行的毫秒级分桶，并覆盖内部调用的秒级等待。两端使用同一组边界。
	bounds := grpcprom.WithHistogramBuckets(append(buckets, 2.5, 5, 10))
	client := grpcprom.NewClientMetrics(grpcprom.WithClientHandlingTimeHistogram(bounds))
	server := grpcprom.NewServerMetrics(grpcprom.WithServerHandlingTimeHistogram(bounds))
	registry.MustRegister(client, server)
	return client.UnaryClientInterceptor(), server.UnaryServerInterceptor()
})
