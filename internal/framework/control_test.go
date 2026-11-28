package framework

import (
	"context"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	controlpb "github.com/ngnl47/tx/modules/control/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestControlServerDrainsThroughCoordinator(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	defer func() { root.Cancel(); root.WaitDoneAndWaitGroupWait() }()
	host := &blockingDrainHost{started: make(chan struct{}), release: make(chan struct{})}
	coordinator := newDrainCoordinator(host, time.Second)
	server, err := startControlServer(root, "127.0.0.1:0", controlServerOptions{Lifecycle: coordinator})
	if err != nil {
		t.Fatalf("StartControlServer returned error: %v", err)
	}
	connection, err := grpc.NewClient(server.endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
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
