// Package gatecmdtest 为独立接入测试提供真实 Unary 监听、目录和客户端。
package gatecmdtest

import (
	"context"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
	"google.golang.org/grpc"
)

type Fixture struct {
	Client    rpc.Client
	directory *discovery.ServiceDirectory
	instances []discovery.Instance
}

func New(t testing.TB) *Fixture {
	t.Helper()
	d := discovery.NewServiceDirectory()
	pool := rpc.NewClient(d)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := pool.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return &Fixture{Client: pool.Client(), directory: d}
}

// Serve 启动一个真实的确认命令宿主，返回可用于联合登记的 Unary 地址。
func (f *Fixture) Serve(t testing.TB, id string, register func(grpc.ServiceRegistrar) error, opts ...grpc.ServerOption) string {
	t.Helper()
	h, err := rpc.NewHost("127.0.0.1:0", opts...)
	if err != nil {
		t.Fatal(err)
	}
	tasks := lifecycle.NewWaitGroupContext(t.Context())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.Stop(ctx); err != nil {
			t.Error(err)
		}
		if err := tasks.CancelAndWait(ctx); err != nil {
			t.Error(err)
		}
	})
	if err = h.Register(register); err != nil {
		t.Fatal(err)
	}
	if err = h.Start(tasks, func(err error) { t.Error(err) }); err != nil {
		t.Fatal(err)
	}
	f.instances = append(f.instances, discovery.Instance{ID: id, Services: []string{"gate"}, Status: discovery.StatusRunning, Endpoint: h.Endpoint()})
	if err = f.directory.Replace(f.instances); err != nil {
		t.Fatal(err)
	}
	return h.Endpoint()
}
