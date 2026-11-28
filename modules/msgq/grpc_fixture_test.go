package msgq

import (
	"net"
	"testing"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func startMailboxTestEndpoint(t testing.TB, mailbox *Server) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	if err := RegisterSessionControlService(server, mailbox); err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	return listener.Addr().String()
}

func startMailboxTestGRPC(t testing.TB, mailbox *Server) msgqpb.SessionControlServiceClient {
	t.Helper()
	transport, err := grpc.NewClient(startMailboxTestEndpoint(t, mailbox), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return msgqpb.NewSessionControlServiceClient(transport)
}
