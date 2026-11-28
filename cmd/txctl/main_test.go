package main

import (
	"bytes"
	"context"
	"net"

	"testing"

	"github.com/ngnl47/tx/modules/control"
	controlpb "github.com/ngnl47/tx/modules/control/pb"
	"github.com/ngnl47/tx/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestRunStorageIOPrintsLosslessSnapshot(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	if err := control.RegisterStorageIOService(server, cliIOProvider{}); err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	var output bytes.Buffer
	if err := run(context.Background(), []string{"--endpoint", "control", "storage-io"}, &output, bufconnDialer(listener)); err != nil {
		t.Fatal(err)
	}
	var snapshot controlpb.StorageIOSnapshot
	if err := protojson.Unmarshal(output.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.GetInstanceId() != "instance-1" || len(snapshot.GetStats()) != 1 || snapshot.GetStats()[0].GetCalls() != 9007199254740993 {
		t.Fatalf("snapshot = %+v", &snapshot)
	}
}

type cliIOProvider struct{}

func (cliIOProvider) StorageIOStats() control.StorageIOSnapshot {
	return control.StorageIOSnapshot{InstanceID: "instance-1", Stats: []storage.IOStat{{Backend: "redis", Operation: "get", Calls: 9007199254740993}}}
}

func TestRunCallsDrainAndPrintsLifecycleState(t *testing.T) {
	listener, server := newControlTestServer(t, controlpb.LifecycleState_LIFECYCLE_STATE_DRAINING, "")
	defer server.Stop()

	var output bytes.Buffer
	err := run(context.Background(), []string{"--endpoint", "control", "drain"}, &output, bufconnDialer(listener))
	if err != nil {
		t.Fatalf("run drain returned error: %v", err)
	}
	if got, want := output.String(), "state=draining\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func TestRunReturnsErrorForFailedLifecycleState(t *testing.T) {
	listener, server := newControlTestServer(t, controlpb.LifecycleState_LIFECYCLE_STATE_FAILED, "drain failed")
	defer server.Stop()

	var output bytes.Buffer
	err := run(context.Background(), []string{"--endpoint", "control", "wait-drained"}, &output, bufconnDialer(listener))
	if err == nil {
		t.Fatal("run wait-drained error = nil, want failed lifecycle error")
	}
	if got, want := output.String(), "state=failed\nerror=drain failed\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func newControlTestServer(t *testing.T, state controlpb.LifecycleState, message string) (*bufconn.Listener, *grpc.Server) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	controlpb.RegisterLifecycleServiceServer(server, controlTestServer{state: state, message: message})
	go func() { _ = server.Serve(listener) }()
	return listener, server
}

func bufconnDialer(listener *bufconn.Listener) dialFunc {
	return func(context.Context, string) (net.Conn, error) {
		return listener.Dial()
	}
}

type controlTestServer struct {
	controlpb.UnimplementedLifecycleServiceServer
	state   controlpb.LifecycleState
	message string
}

func (server controlTestServer) Status(context.Context, *controlpb.Empty) (*controlpb.LifecycleStatus, error) {
	return server.status(), nil
}

func (server controlTestServer) Drain(context.Context, *controlpb.Empty) (*controlpb.LifecycleStatus, error) {
	return server.status(), nil
}

func (server controlTestServer) WaitDrained(context.Context, *controlpb.Empty) (*controlpb.LifecycleStatus, error) {
	return server.status(), nil
}

func (server controlTestServer) status() *controlpb.LifecycleStatus {
	return &controlpb.LifecycleStatus{State: server.state, Error: server.message}
}
