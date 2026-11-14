package msgq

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
			c.publishCapacity = instanceconn.Share(publishQueueCapacity, d.connections, i)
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

func (p *targetConnection) OnRoleRejection(f func(RoleBinding)) {
	for _, c := range p.lanes {
		c.OnRoleRejection(f)
	}
}
func (p *targetConnection) SendSession(ctx context.Context, sid, roleID int64, b []byte) error {
	return p.lanes.Select(uint64(roleID)).SendSession(ctx, sid, roleID, b)
}
func (p *targetConnection) SendRole(ctx context.Context, r RoleBinding, b []byte) error {
	return p.lanes.Select(uint64(r.RoleID)).SendRole(ctx, r, b)
}
