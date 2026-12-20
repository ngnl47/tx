package gate

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/network"
)

// 三条真实连接共用一批下行。第一条由委托拒绝，其余两条仍按物理订阅接收。
// 用最后一条物理直发作为顺序屏障，确认已接管和已拒绝的帧均未回退。
func TestGateMixedDelivery(t *testing.T) {
	f := setup(t)
	f.Server.Protocol = network.TCP
	rejected := errors.New("邮箱拒绝")
	const managed = 1
	f.Hooks.Push = func(_ context.Context, k drpc.Session, id int64, _ bool, b []byte) (bool, error) {
		if k == drpc.Conn && id == managed {
			switch string(b[len(b)-1:]) {
			case "a":
				return true, nil
			case "b":
				return false, rejected
			}
		}
		return false, nil
	}
	f.Hooks.Subscription = func(_ context.Context, r SubscriptionRequest) ([]int64, error) {
		return []int64{managed}, nil
	}
	f.Hooks.BatchPush = func(_ context.Context, r BatchPushRequest, candidates []BatchRecipient, _ []byte) (BatchPushResult, error) {
		if r.Operation == BatchPublish {
			for _, v := range candidates {
				if v.CID == managed {
					t.Error("委托订阅泄露到原生频道")
				}
			}
			return BatchPushResult{}, nil
		}
		return BatchPushResult{HandledCIDs: []int64{managed}}, rejected
	}
	f.start(t)
	ids := make([]int64, 3)
	messages := make([]chan string, 3)
	for i := range ids {
		ch := make(chan string, 8)
		messages[i] = ch
		_, s := f.dial(t, func(m client.Message) { ch <- string(m.Data) })
		ids[i] = s.ID()
	}
	if ids[0] != managed {
		t.Fatal(ids)
	}
	msg := func(v string) link.Message { return link.Message{Route: 72, Seq: 7, Data: []byte(v)} }
	push := func(body string) error {
		return f.down.Push(f.ctx, link.Target{Kind: drpc.Conn, GID: f.ID, ID: managed}, msg(body), false, true)
	}
	check(t, push("a"))
	if err := push("b"); !errors.Is(err, transport.ErrUnknownError) {
		t.Fatal("委托拒绝被误判为位置缺失或成功", err)
	}
	check(t, f.down.Subscription(f.ctx, drpc.Conn, f.ID, ids, "notice", true))
	if n, err := f.down.Publish(f.ctx, "notice", msg("topic"), false, true); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	check(t, f.down.Subscription(f.ctx, drpc.Conn, f.ID, ids, "notice", false))
	if n, err := f.down.Publish(f.ctx, "notice", msg("left"), false, true); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := f.down.Multicast(f.ctx, drpc.Conn, f.ID, ids, msg("group"), false, true); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := f.down.Broadcast(f.ctx, drpc.Conn, msg("all"), false, true); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := f.down.Multicast(f.ctx, drpc.Conn, f.ID, []int64{managed, 999}, msg("none"), false, true); n != 0 || !errors.Is(err, transport.ErrUnknownError) {
		t.Fatal(n, err)
	}
	check(t, push("end"))
	if got := wait(t, messages[0]); got != "end" {
		t.Fatal("受管连接误收", got)
	}
	for _, ch := range messages[1:] {
		for _, v := range []string{"topic", "group", "all"} {
			if got := wait(t, ch); got != v {
				t.Fatal(got, v)
			}
		}
	}
	for _, reason := range []string{"batch_partial", "batch_partial", "batch"} {
		if got := wait(t, f.failures); got != reason {
			t.Fatal(got, reason)
		}
	}
	if len(f.failures) != 0 {
		t.Fatal("重复记录批次失败")
	}
}

// 测试方保留一份。接管、拒绝、未命中、停服都必须恰好归还一份。
func TestDelegateOwnership(t *testing.T) {
	var calls int
	p := provider{New(Options{Hooks: Hooks{
		Push: func(_ context.Context, _ drpc.Session, id int64, _ bool, _ []byte) (bool, error) {
			calls++
			if id == 1 {
				return true, nil
			}
			if id == 2 {
				return false, transport.ErrInvalidMessage
			}
			return false, nil
		},
	}})}
	p.state.Store(uint32(drpc.Work))
	for i, want := range []error{nil, transport.ErrInvalidMessage, transport.ErrNotFoundSession, net.ErrClosed} {
		if i == 3 {
			p.state.Store(uint32(drpc.Shut))
		}
		b := buffer.Wrap([]byte("body"))
		b.Share(2)
		err := p.Push(t.Context(), drpc.Conn, int64(i+1), false, b)
		if !errors.Is(err, want) || !b.Resize(4) {
			t.Fatal(i, err)
		}
		b.Release()
	}
	if calls != 3 {
		t.Fatal("关闭后仍调用委托")
	}
}
