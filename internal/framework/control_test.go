package framework

import (
	"context"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/control"
	controlpb "github.com/ngnl47/tx/modules/control/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// 控制面早于服务开放。过早的排水请求不能让后续请求直接复用一份虚假的成功结果。
func TestControlDrainDuringStartup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var app *Server
	var client controlpb.LifecycleServiceClient
	service := phasedService{
		testService: testService{spec: Spec{Name: "game"}},
		initHook:    func(Context) error { return nil },
		startHook: func(context.Context) error {
			conn, err := grpc.NewClient(app.control.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			t.Cleanup(func() { _ = conn.Close() })
			client = controlpb.NewLifecycleServiceClient(conn)
			if _, err := client.Drain(ctx, &controlpb.Empty{}); err != nil {
				return err
			}
			if result, err := client.WaitDrained(ctx, &controlpb.Empty{}); err == nil || status.Convert(err).Message() != lifecycle.ErrNotReady.Error() {
				t.Errorf("启动期间应报告尚未就绪，实际结果 %v，错误 %v", result, err)
			}
			return nil
		},
	}
	var err error
	app, err = New(Config{AppID: "early-drain"}, WithService(service))
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(ctx, RunOptions{Services: []string{"game"}, ControlListen: "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	if _, err := client.Drain(ctx, &controlpb.Empty{}); err != nil {
		t.Fatal(err)
	}
	if result, err := client.WaitDrained(ctx, &controlpb.Empty{}); err != nil || result.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINED {
		t.Fatalf("服务启动后再次排水失败 %v，错误 %v", result, err)
	}
	if state, _ := app.ServiceStatus("game"); state.State != lifecycle.ServiceDraining {
		t.Fatalf("控制面报告排水完成，服务状态却是 %v", state)
	}
}

func TestControlServerDrainsThroughCoordinator(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	defer func() { root.Cancel(); root.WaitDoneAndWaitGroupWait() }()
	host := &blockingDrainHost{started: make(chan struct{}), release: make(chan struct{})}
	coordinator := newDrainServer(t, host.Drain, time.Second)
	server, err := control.StartServer(root, "127.0.0.1:0", control.ServerOptions{Lifecycle: coordinator})
	if err != nil {
		t.Fatalf("StartControlServer returned error: %v", err)
	}
	connection, err := grpc.NewClient(server.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial control framework: %v", err)
	}
	defer connection.Close()
	client := controlpb.NewLifecycleServiceClient(connection)
	if response, err := client.Drain(context.Background(), &controlpb.Empty{}); err != nil || response.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINING {
		t.Fatalf("Drain = %#v, %v", response, err)
	}
	<-host.started
	close(host.release)
	if response, err := client.WaitDrained(context.Background(), &controlpb.Empty{}); err != nil || response.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINED {
		t.Fatalf("WaitDrained = %#v, %v", response, err)
	}
}
