package call

import (
	"context"
	"errors"
	"testing"

	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/tracing"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type gateRequest struct {
	*sourceRequest
	next error
}

func (r *gateRequest) Next() error { return r.next }

// 入口拒绝仍由原栈反馈。成功交付的请求只能由消费者在正常处理或清队时结束根段。
func TestGateRouteTraceSettlement(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(rec))
	tracing.SetProvider(tp, nil)
	t.Cleanup(func() { tracing.SetProvider(nil, nil); _ = tp.Shutdown(context.Background()) })
	method := &metrics.ActorMethod{Method: "Role.Ping", Command: "Ping"}
	for _, mode := range []string{"拒绝", "清队", "返回", "异常"} {
		t.Run(mode, func(t *testing.T) {
			rec.Reset()
			req := &gateRequest{sourceRequest: &sourceRequest{ctx: t.Context(), gate: "gate"}}
			if mode == "拒绝" {
				req.next = errors.New("投递失败")
			}
			failures := 0
			fail := func(c node.Context, err error) error {
				failures++
				if c != req || err != req.next {
					t.Error("错误反馈身份不匹配")
				}
				return nil
			}
			entry := GateRoute(method, fail)
			entry.Handler(req)
			if req.next == nil && len(rec.Ended()) != 0 {
				t.Fatal("提交后提前结束")
			}
			switch mode {
			case "清队":
				entry.Discard(req)
			case "返回", "异常":
				func() {
					defer func() {
						if (recover() != nil) != (mode == "异常") {
							t.Error("改变了 panic 语义")
						}
					}()
					HandleGate(req, method, func(c node.Context) ([]byte, error) {
						Begin(c, method)
						if mode == "异常" {
							panic("分派中断")
						}
						return nil, nil
					}, fail)
				}()
			}
			ended := rec.Ended()
			if len(ended) != 1 || ended[0].Name() != "Gate Ping" || (ended[0].Status().Code == codes.Error) != (mode != "返回") {
				t.Fatalf("根段未正确结算 %v", ended)
			}
			if (req.next == nil && failures != 0) || (req.next != nil && failures != 1) {
				t.Fatal("错误响应次数", failures)
			}
		})
	}
}
