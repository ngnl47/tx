package rpc

import (
	"context"

	"github.com/ngnl47/tx/internal/instanceconn"
	"github.com/ngnl47/tx/modules/discovery"
)

// Dial 建立目标实例的连接组，控制调用复用第一条连接。
func (d *GRPCDialer) Dial(_ context.Context, instance discovery.Instance) (Connection, error) {
	if d == nil || d.credentials == nil {
		return nil, ErrTransportCredentialsNil
	}
	lanes, err := instanceconn.OpenPool(d.connections, func(i int) (*grpcConnection, error) {
		c, err := d.dial(instance)
		if err == nil {
			c.maxItems = instanceconn.Share(streamQueueItems, d.connections, i)
			c.maxBytes = instanceconn.Share(streamQueueBytes, d.connections, i)
		}
		return c, err
	})
	if err != nil {
		return nil, err
	}
	return &targetConnection{lanes[0], lanes}, nil
}

type targetConnection struct {
	*grpcConnection
	lanes instanceconn.Pool[*grpcConnection]
}

func (p *targetConnection) Close() error { return p.lanes.Close() }

func (p *targetConnection) TellStream(ctx context.Context, d Delivery) error {
	return p.lanes.Select(d.OrderKey).TellStream(ctx, d)
}
