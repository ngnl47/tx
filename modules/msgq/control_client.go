package msgq

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/modules/discovery"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var ErrTransportCredentialsNil = errors.New("msgq: transport credentials are nil")

// GRPCSessionControlDialer 只建立跨 Gate 会话控制连接，不持有业务发送队列。
type GRPCSessionControlDialer struct {
	credentials credentials.TransportCredentials
	options     []grpc.DialOption
}

// NewGRPCSessionControlDialer 由调用方显式选择凭证，连接归 SessionControlRouter 关闭。
func NewGRPCSessionControlDialer(c credentials.TransportCredentials, options ...grpc.DialOption) (*GRPCSessionControlDialer, error) {
	if c == nil {
		return nil, ErrTransportCredentialsNil
	}
	return &GRPCSessionControlDialer{credentials: c, options: append([]grpc.DialOption(nil), options...)}, nil
}

func (d *GRPCSessionControlDialer) DialSessionControl(_ context.Context, instance discovery.Instance) (SessionControlConnection, error) {
	options := append([]grpc.DialOption{grpc.WithTransportCredentials(d.credentials)}, d.options...)
	connection, err := grpc.NewClient("passthrough:///"+instance.Endpoint, options...)
	if err != nil {
		return nil, err
	}
	return &grpcSessionControlConnection{connection: connection, client: msgqpb.NewSessionControlServiceClient(connection)}, nil
}

type grpcSessionControlConnection struct {
	connection *grpc.ClientConn
	client     msgqpb.SessionControlServiceClient
}

func (c *grpcSessionControlConnection) Close() error { return c.connection.Close() }

func headerToProto(h SessionHeader) *msgqpb.SessionHeader {
	return &msgqpb.SessionHeader{RoleId: h.RoleID, SessionId: h.SessionID, ConnectionId: h.ConnectionID}
}
