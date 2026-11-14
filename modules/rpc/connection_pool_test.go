package rpc

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ngnl47/tx/modules/discovery"
	"google.golang.org/grpc/credentials/insecure"
)

// 阻塞实际 Send 后打满额度，确认超时项没有写出，成功项在本地接纳时已拥有载荷。
func TestTellWaitAndTimeout(t *testing.T) {
	c, _, wire := newHeldFrame(t)
	if err := tell(t.Context(), c, "first", make([]byte, streamQueueBytes-512)); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, wire.frames)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := tell(ctx, c, "expired", make([]byte, 512)); !errors.Is(err, ErrTellQueueFull) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{7}, 512)
	finished := make(chan error, 1)
	go func() { finished <- tell(t.Context(), c, "second", payload) }()
	waitUntil := time.Now().Add(time.Second)
	for {
		c.stream.mu.Lock()
		waiting := c.stream.waitHead != nil
		c.stream.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(waitUntil) {
			t.Fatal("后续 Tell 未进入等待队列")
		}
		time.Sleep(time.Millisecond)
	}
	wire.release <- nil
	if err := awaitValue(t, finished); err != nil {
		t.Fatal(err)
	}
	payload[0] = 8
	frame := awaitValue(t, wire.frames)
	if len(frame.Items) != 1 || frame.Items[0].Delivery.MessageType != "second" || frame.Items[0].Delivery.Payload[0] != 7 {
		t.Fatal("超时项写出或载荷未移交")
	}
	wire.release <- nil
}
func TestPhysicalConnections(t *testing.T) {
	d, _ := NewGRPCDialerWithConnections(2, insecure.NewCredentials())
	c, err := d.Dial(t.Context(), discovery.Instance{Endpoint: "localhost:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	p := c.(*targetConnection)
	if p.lanes.Select(1).connection == p.lanes.Select(2).connection || p.lanes.Select(1) != p.lanes.Select(3) || p.lanes[0].maxItems+p.lanes[1].maxItems != 1024 || p.lanes[0].maxBytes+p.lanes[1].maxBytes != 8<<20 {
		t.Fatal("角色选连接或总额度错误")
	}
}
