package msgq

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport/grpctarget"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func startMailboxTestEndpoint(t testing.TB, mailbox *Server, options ...grpc.ServerOption) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(options...)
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

func TestSessionControlRequiresSingleTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mailbox := admissionServer(t)
	client := startMailboxTestGRPC(t, mailbox)
	request := &msgqpb.LogicalSessionRequest{RoleId: 47, SessionId: 11}
	if _, err := client.TerminateLogicalSession(ctx, request); status.Code(err) != codes.Unavailable {
		t.Fatalf("缺少目标实例时应拒绝调用: %v", err)
	}
	duplicate := grpctarget.WithInstance(grpctarget.WithInstance(ctx, mailbox.instanceID), mailbox.instanceID)
	if _, err := client.TerminateLogicalSession(duplicate, request); status.Code(err) != codes.Unavailable {
		t.Fatalf("重复目标实例时应拒绝调用: %v", err)
	}
}
