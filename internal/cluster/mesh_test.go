package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/mesh"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	pb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func healthServer(t *testing.T, state pb.HealthCheckResponse_ServingStatus) *mesh.Server {
	t.Helper()
	s, err := mesh.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := health.NewServer()
	h.SetServingStatus("", state)
	pb.RegisterHealthServer(s, h)
	done := make(chan error, 1)
	go func() { done <- s.Serve() }()
	t.Cleanup(func() {
		s.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return s
}

func checkHealth(ctx context.Context, c *mesh.Client) (pb.HealthCheckResponse_ServingStatus, error) {
	var resp pb.HealthCheckResponse
	err := c.Call(ctx, "grpc.health.v1.Health", "Check", &pb.HealthCheckRequest{}, &resp)
	return resp.Status, err
}

func TestMeshDirectAndClose(t *testing.T) {
	server := healthServer(t, pb.HealthCheckResponse_SERVING)
	m := NewMesh(nil)
	target := "direct://" + server.Addr()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	c, err := m.Client(target)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := checkHealth(ctx, c); err != nil || state != pb.HealthCheckResponse_SERVING {
		t.Fatal(state, err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			got, err := m.Client(target)
			if err == nil && got != c || err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("重复或异常连接 %v", err)
			}
		})
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if _, err = m.Client(target); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	if _, err = checkHealth(ctx, c); err == nil {
		t.Fatal("关闭后旧客户端仍可用")
	}
}

// 保留旧服务端监听，证明请求切换和摘除来自成员快照，而非网络中断。
func TestMeshRegistryUpdate(t *testing.T) {
	addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD")
	if addr == "" {
		t.Skip("需要独占测试 etcd")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r, err := registry.Open([]string{addr}, "tx-mesh-"+rand.Text())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	one := healthServer(t, pb.HealthCheckResponse_SERVING)
	two := healthServer(t, pb.HealthCheckResponse_NOT_SERVING)
	member := &registry.ServiceInstance{ID: "game-a", Name: "mesh", Kind: "mesh", Endpoint: one.Endpoint()}
	if err = r.Register(ctx, member); err != nil {
		t.Fatal(err)
	}
	m := NewMesh(r)
	defer m.Close()
	c, err := m.Client("direct://game-a")
	if err != nil {
		t.Fatal(err)
	}
	expect := func(want pb.HealthCheckResponse_ServingStatus) {
		t.Helper()
		for {
			got, err := checkHealth(ctx, c)
			if want == pb.HealthCheckResponse_UNKNOWN && status.Code(err) == codes.Unavailable {
				return
			}
			if got == want && err == nil {
				return
			}
			if ctx.Err() != nil {
				t.Fatal("定向地址未更新", want, got, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	expect(pb.HealthCheckResponse_SERVING)
	member.Endpoint = two.Endpoint()
	if err = r.Register(ctx, member); err != nil {
		t.Fatal(err)
	}
	expect(pb.HealthCheckResponse_NOT_SERVING)
	if err = r.Deregister(ctx, member); err != nil {
		t.Fatal(err)
	}
	expect(pb.HealthCheckResponse_UNKNOWN)
	member.Endpoint = one.Endpoint()
	if err = r.Register(ctx, member); err != nil {
		t.Fatal(err)
	}
	expect(pb.HealthCheckResponse_SERVING)
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = r.Deregister(ctx, member); err != nil {
		t.Fatal("关闭 Mesh 误关共享 Registry", err)
	}
}
