package node

import (
	"context"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/metrics"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// 复用真实生成的 Unary 服务，模拟解包后将独占请求交给本代并等待执行结果。
type actorHealth struct {
	pb.UnimplementedHealthServer
	kind *ActorKind
}

func (s actorHealth) Check(ctx context.Context, req *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	if req.Service == "panic" {
		panic("准入回调异常")
	}
	a, err := s.kind.Lookup(42)
	if err != nil {
		return nil, err
	}
	done := make(chan ActorResult, 1)
	if err = a.Submit(ctx, 71, 11, req, func(out ActorResult) { done <- out }); err != nil {
		return nil, err
	}
	select {
	case out := <-done:
		if out.Err != nil {
			return nil, out.Err
		}
		reply := new(pb.HealthCheckResponse)
		return reply, proto.Unmarshal(out.Body, reply)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// 只验证宿主的 StatsHandler 能把 W3C 父链带到 Actor，不引入应用的 otelgrpc 依赖。
type meshTrace struct{}

func (meshTrace) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if v := metadata.ValueFromIncomingContext(ctx, "traceparent"); len(v) == 1 {
		return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": v[0]})
	}
	return ctx
}

func (meshTrace) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (meshTrace) HandleConn(context.Context, stats.ConnStats)                       {}
func (meshTrace) HandleRPC(context.Context, stats.RPCStats)                         {}

func meshInternalCounts(t *testing.T) (counts [2]int) {
	t.Helper()
	r := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	for i, side := range []string{"client", "server"} {
		key := "grpc_" + side + `_handled_total{grpc_code="Internal",grpc_method="Check",grpc_service="grpc.health.v1.Health",grpc_type="unary"} `
		if _, rest, ok := strings.Cut(r.Body.String(), key); ok {
			_, err := fmt.Sscan(rest, &counts[i])
			check(t, err)
		}
	}
	return counts
}

func TestNodeMeshActor(t *testing.T) {
	f := setup(t)
	dial, serve := metrics.MeshUnaryInterceptors()
	f.Mesh = cluster.NewMesh(f.Registry, grpc.WithChainUnaryInterceptor(dial))
	t.Cleanup(func() { check(t, f.Mesh.Close()) })
	f.ServerOptions = []grpc.ServerOption{grpc.UnaryInterceptor(serve), grpc.StatsHandler(meshTrace{})}
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })

	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	const tid = "0123456789abcdef0123456789abcdef"
	k, err := n.RegisterActorKind("role", 4, nil)
	check(t, err)
	check(t, k.AddMethod(11, func(c Context, input any) ([]byte, error) {
		parent := trace.SpanContextFromContext(c.Context())
		if _, ok := c.Context().Deadline(); !ok || !parent.IsRemote() || parent.TraceID().String() != tid {
			t.Error("调用期限或父链丢失")
		}
		if c.UID() != 71 || c.Actor().ID() != 42 {
			t.Error("请求或执行身份改变")
		}
		if input.(*pb.HealthCheckRequest).Service != "hold" {
			return nil, status.Error(codes.FailedPrecondition, "业务拒绝")
		}
		close(entered)
		<-resume
		return proto.Marshal(&pb.HealthCheckResponse{Status: pb.HealthCheckResponse_SERVING})
	}))
	check(t, n.RegisterService(&pb.Health_ServiceDesc, actorHealth{kind: k}))
	check(t, n.Start(f.ctx))
	_, _, err = k.Activate(f.ctx, 42)
	check(t, err)

	// 没有服务提供者的调用节点可借用同一个定向客户端，退出时不能关闭它。
	source := f.Options
	source.ID += "-caller"
	caller := New(source)
	t.Cleanup(func() { check(t, caller.Destroy()) })
	check(t, caller.Start(f.ctx))
	target := "direct://" + f.ID
	client, err := caller.MeshClient(target)
	check(t, err)
	shared, err := f.Mesh.Client(target)
	check(t, err)
	if client != shared {
		t.Fatal("同一宿主重复创建客户端")
	}
	check(t, caller.Destroy())

	member := func(state string) {
		t.Helper()
		for _, name := range []string{"node", "mesh"} {
			for {
				all, err := f.Registry.Services(f.ctx, name)
				check(t, err)
				if state == "" && len(all) == 0 {
					break
				}
				if len(all) == 1 && all[0].ID == f.ID && all[0].Alias == f.Name && all[0].State == state {
					if name == "mesh" && !slices.Equal(all[0].Services, []string{pb.Health_ServiceDesc.ServiceName}) {
						t.Fatal(all[0].Services)
					}
					break
				}
				select {
				case <-f.ctx.Done():
					t.Fatalf("%s 成员未更新至 %s", name, state)
				case <-time.After(time.Millisecond):
				}
			}
		}
	}
	member("work")
	ctx, cancel := context.WithTimeout(f.ctx, 8*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+tid+"-0123456789abcdef-01")
	call := func(op string) error {
		var reply pb.HealthCheckResponse
		err := client.Call(ctx, pb.Health_ServiceDesc.ServiceName, "Check", &pb.HealthCheckRequest{Service: op}, &reply)
		if err == nil && reply.Status != pb.HealthCheckResponse_SERVING {
			t.Error("未收到 Actor 结果")
		}
		return err
	}
	before := meshInternalCounts(t)
	if err := call("panic"); status.Code(err) != codes.Internal {
		t.Fatal(err)
	}
	if after := meshInternalCounts(t); after != [2]int{before[0] + 1, before[1] + 1} {
		t.Fatal("恢复后的 Internal 统计错误", before, after)
	}
	if err := call("reject"); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("未保留 Actor 错误", err)
	}

	result, closed := make(chan error, 1), make(chan error, 1)
	go func() { result <- call("hold") }()
	wait(t, entered)
	check(t, n.Quiesce())
	check(t, n.ReleaseNodeBindings())
	go func() { closed <- n.Close() }()
	member("hang")
	select {
	case <-closed:
		t.Fatal("Actor 仍在执行时关闭已返回")
	case <-result:
		t.Fatal("Actor 仍在执行时调用已返回")
	default:
	}
	release()
	check(t, wait(t, result))
	check(t, wait(t, closed))
	check(t, n.Destroy())
	member("")
}
