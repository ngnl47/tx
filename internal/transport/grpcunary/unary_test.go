package grpcunary

import (
	"context"
	"fmt"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type failingHealth struct{ pb.UnimplementedHealthServer }

func (failingHealth) Check(context.Context, *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	panic("业务方法异常")
}

// 在真实调用中核对两端只采集一次，恢复后的错误也必须沿原父链结束。
func TestUnaryPanicObservation(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	provider := sdk.NewTracerProvider(sdk.WithSpanProcessor(rec))
	tracing.SetProvider(provider, nil)
	t.Cleanup(func() {
		tracing.SetProvider(nil, nil)
		_ = provider.Shutdown(context.Background())
	})
	dial, serve := Options(true)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(append(serve, grpc.ChainUnaryInterceptor(Recover))...)
	pb.RegisterHealthServer(server, failingHealth{})
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient(listener.Addr().String(), append(dial, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	counts := func() (n [2]int) {
		r := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
		for i, side := range []string{"client", "server"} {
			key := "grpc_" + side + `_handled_total{grpc_code="Internal",grpc_method="Check",grpc_service="grpc.health.v1.Health",grpc_type="unary"} `
			if _, rest, ok := strings.Cut(r.Body.String(), key); ok {
				if _, err := fmt.Sscan(rest, &n[i]); err != nil {
					t.Fatal(err)
				}
			}
		}
		return n
	}
	before := counts()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx, parent := tracing.Root(ctx, "入口")
	_, err = pb.NewHealthClient(conn).Check(ctx, &pb.HealthCheckRequest{})
	parent.End()
	server.GracefulStop()
	if status.Code(err) != codes.Internal {
		t.Fatal("未返回 Internal", err)
	}
	if after := counts(); after != [2]int{before[0] + 1, before[1] + 1} {
		t.Fatalf("两端 Internal 次数 %v → %v", before, after)
	}
	spans := rec.Started()
	if len(spans) != 3 || len(rec.Ended()) != 3 || spans[1].SpanKind() != trace.SpanKindClient || spans[2].SpanKind() != trace.SpanKindServer ||
		spans[1].Parent().SpanID() != parent.SpanContext().SpanID() || spans[2].Parent().SpanID() != spans[1].SpanContext().SpanID() ||
		spans[2].SpanContext().TraceID() != parent.SpanContext().TraceID() {
		t.Fatal("入口、客户端、服务端的追踪父链或结束次数不符")
	}
}
