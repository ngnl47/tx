package msgq

import (
	"context"
	"google.golang.org/grpc"
	"net"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/discovery"
	"google.golang.org/grpc/credentials/insecure"
)

func TestPublishPhysicalConnections(t *testing.T) {
	d, _ := NewGRPCDialerWithConnections(2, insecure.NewCredentials())
	c, err := d.Dial(t.Context(), discovery.Instance{Endpoint: "localhost:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	p := c.(*targetConnection)
	if p.lanes.Select(1).connection == p.lanes.Select(2).connection || p.lanes.Select(1) != p.lanes.Select(3) || p.lanes[0].publishCapacity+p.lanes[1].publishCapacity != 256 {
		t.Fatal("角色选连接或总额度错误")
	}
}

// 同一角色使用偶数 SID 发 Notify、用奇数 RoleID 发 Pong；用奇偶两个角色覆盖当前两条发布连接。
func TestMixedPublishOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	store := &testSessionStore{}
	mailbox, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: store, MaxBacklogMessages: 8})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	host := grpc.NewServer()
	if err := RegisterMailboxService(host, mailbox); err != nil {
		t.Fatal(err)
	}
	go host.Serve(listener)
	defer host.Stop()
	d, _ := NewGRPCDialerWithConnections(2, insecure.NewCredentials())
	c, err := d.Dial(ctx, discovery.Instance{Endpoint: listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, h := range []SessionHeader{{RoleID: 47, SessionID: 10, ConnectionID: 1}, {RoleID: 48, SessionID: 11, ConnectionID: 2}} {
		if err := mailbox.Init(ctx, InitRequest{Header: h}); err != nil {
			t.Fatal(err)
		}
		b, found, err := store.FindRole(ctx, h.RoleID)
		if err != nil || !found {
			t.Fatal("角色归属", err)
		}
		if err := c.SendSession(ctx, h.SessionID, h.RoleID, []byte("Notify")); err != nil {
			t.Fatal(err)
		}
		if err := c.SendRole(ctx, b, []byte("Pong")); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"Notify", "Pong"} {
			m, err := mailbox.Fetch(ctx, FetchRequest{Header: h})
			if err != nil || string(m.Payload) != want {
				t.Fatalf("role=%d want=%s err=%v", h.RoleID, want, err)
			}
		}
	}
}
