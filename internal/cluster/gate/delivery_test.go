package gate

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// 三条真实连接共用一批下行。第一条由委托拒绝，其余两条仍按物理订阅接收。
// 用最后一条物理直发作为顺序屏障，确认已接管和已拒绝的帧均未回退。
func TestGateMixedDelivery(t *testing.T) {
	f := setup(t)
	f.Server.Protocol = network.TCP
	rejected := errors.New("邮箱拒绝")
	const managed = 1
	f.Hooks.Push = func(_ context.Context, k oneway.Session, id int64, _ bool, b []byte) (bool, error) {
		if k == oneway.Conn && id == managed {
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
		return f.down.Push(f.ctx, link.Target{Kind: oneway.Conn, GID: f.ID, ID: managed}, msg(body), false, true)
	}
	check(t, push("a"))
	if err := push("b"); !errors.Is(err, transport.ErrUnknownError) {
		t.Fatal("委托拒绝被误判为位置缺失或成功", err)
	}
	check(t, f.down.Subscription(f.ctx, oneway.Conn, f.ID, ids, "notice", true))
	if n, err := f.down.Publish(f.ctx, "notice", msg("topic"), false, true); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	check(t, f.down.Subscription(f.ctx, oneway.Conn, f.ID, ids, "notice", false))
	if n, err := f.down.Publish(f.ctx, "notice", msg("left"), false, true); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := f.down.Multicast(f.ctx, oneway.Conn, f.ID, ids, msg("group"), false, true); n != 2 || err == nil {
		t.Fatal(n, err)
	}
	if n, err := f.down.Broadcast(f.ctx, oneway.Conn, msg("all"), false, true); n != 2 || err == nil {
		t.Fatal(n, err)
	}
	if n, err := f.down.Multicast(f.ctx, oneway.Conn, f.ID, []int64{managed, 999}, msg("none"), false, true); n != 0 || !errors.Is(err, transport.ErrUnknownError) {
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

// 单槽下最后的广播作为读取屏障，精确核对组播去重及频道范围。多槽不承诺批次全序。
func TestGateOneWayBatches(t *testing.T) {
	f := setup(t)
	f.Connections = 1
	f.start(t)
	first, second := make(chan string, 4), make(chan string, 4)
	_, a := f.dial(t, func(m client.Message) { first <- string(m.Data) })
	_, b := f.dial(t, func(m client.Message) { second <- string(m.Data) })
	check(t, f.down.Subscription(f.ctx, oneway.Conn, f.ID, []int64{b.ID()}, "notice", true))
	submitted := func(accepted int64, err error) {
		t.Helper()
		if accepted != 0 || err != nil {
			t.Fatalf("普通批次只确认本地提交，远端接纳数 %d，错误 %v", accepted, err)
		}
	}
	msg := func(v string) link.Message { return link.Message{Route: 72, Data: []byte(v)} }
	submitted(f.down.Multicast(f.ctx, oneway.Conn, f.ID, []int64{a.ID(), a.ID(), 999}, msg("group"), false, false))
	submitted(f.down.Publish(f.ctx, "notice", msg("topic"), false, false))
	submitted(f.down.Broadcast(f.ctx, oneway.Conn, msg("all"), false, false))
	for ch, want := range map[chan string]string{first: "group", second: "topic"} {
		if got := wait(t, ch); got != want {
			t.Fatalf("收到 %s，期望 %s", got, want)
		}
		if got := wait(t, ch); got != "all" {
			t.Fatalf("收到 %s，期望广播", got)
		}
	}
}

// 旧回复已到 Gate，但尚未查找物理连接。让同一 UID 此时换绑，再验证旧回复不会追随新 CID。
// 固定一个发送槽，使后续成功回复可作为旧帧已处理的证据，不依赖定时等待。
func TestGateReplyAcrossCIDReplacement(t *testing.T) {
	f := setup(t)
	f.Connections = 1
	entered, resume := make(chan int64, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	f.Hooks.Push = func(_ context.Context, k oneway.Session, cid int64, _ bool, raw []byte) (bool, error) {
		if k != oneway.Conn {
			t.Error("原 CID 回复变成了 UID 投递")
		}
		if raw[len(raw)-1] == 4 {
			entered <- cid
			<-resume
		}
		return false, nil
	}
	f.start(t)
	defer release()
	push := func(cid int64, seq int32) {
		t.Helper()
		check(t, f.down.Push(f.ctx, link.Target{Kind: oneway.Conn, GID: f.ID, ID: cid}, link.Message{Route: 72, Seq: seq, Data: []byte{byte(seq)}}, false, false))
	}
	oldReplies, newReplies := make(chan int32, 4), make(chan int32, 2)
	oldClient, old := f.dial(t, func(m client.Message) { oldReplies <- m.Seq })
	check(t, f.down.BindGate(f.ctx, f.ID, old.ID(), 42))
	// 同一 CID 看提交顺序，不按请求 Seq 排序。
	order := []int32{3, 1, 2}
	for _, seq := range order {
		push(old.ID(), seq)
	}
	for _, seq := range order {
		if got := wait(t, oldReplies); got != seq {
			t.Fatalf("原 CID 收到序号 %d，预期 %d", got, seq)
		}
	}
	push(old.ID(), 4)
	if got := wait(t, entered); got != old.ID() {
		t.Fatal("迟到回复已改投", got)
	}
	_, next := f.dial(t, func(m client.Message) { newReplies <- m.Seq })
	check(t, f.down.BindGate(f.ctx, f.ID, next.ID(), 42))
	wait(t, oldClient.Done())
	release()
	push(next.ID(), 5)
	if got := wait(t, newReplies); got != 5 || len(oldReplies) != 0 {
		t.Fatal("换绑后误交付旧回复", got)
	}
}

// SID 委托可以接管没有物理连接的目标。其余目标必须确实存在，缺失不阻止同批其他操作。
func TestSubscriptionMissingNativeTarget(t *testing.T) {
	p := provider{New(Options{})}
	p.state.Store(uint32(membership.Work))
	p.opts.Hooks.Subscription = func(context.Context, SubscriptionRequest) ([]int64, error) {
		return []int64{42}, nil
	}
	c := &connection{}
	p.sessions.users[43] = c
	req := SubscriptionRequest{Kind: oneway.User, Targets: []int64{42}, Channel: "news"}
	check(t, p.subscription(t.Context(), req))
	req.Targets = []int64{42, 99, 43}
	if err := p.subscription(t.Context(), req); !errors.Is(err, transport.ErrNotFoundSession) {
		t.Errorf("订阅缺失目标应有错误，实际 %v", err)
	}
	if _, ok := c.topics["news"]; !ok {
		t.Fatal("缺失目标阻止了有效订阅")
	}
	req.Unsubscribe = true
	if err := p.subscription(t.Context(), req); !errors.Is(err, transport.ErrNotFoundSession) {
		t.Errorf("退订缺失目标应有错误，实际 %v", err)
	}
	if len(c.topics) != 0 {
		t.Fatal("缺失目标阻止了有效退订")
	}
}

// 固定在取完物理候选后关闭一条连接，保证既能观察到原生发送失败，也保留另一条的接纳数。
func TestBatchNativeFailureAfterSelection(t *testing.T) {
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 4096})
	check(t, err)
	s := network.Server{Protocol: network.TCP, Address: "127.0.0.1:0"}
	s.Codec = codec
	check(t, s.Start())
	defer s.Stop()
	dialer := network.Client{Protocol: network.TCP, Options: s.Options}
	p := provider{New(Options{})}
	p.state.Store(uint32(membership.Work))
	for range 2 {
		c, err := dialer.Dial(t.Context(), s.Addr())
		check(t, err)
		defer c.Close(true)
		p.sessions.add(&connection{Conn: c})
	}
	p.opts.Hooks.BatchPush = func(_ context.Context, _ BatchPushRequest, candidates []BatchRecipient, _ []byte) (BatchPushResult, error) {
		c := p.sessions.find(oneway.Conn, candidates[0].CID)
		check(t, c.Close(true))
		return BatchPushResult{}, nil
	}
	n, err := p.Broadcast(t.Context(), oneway.Conn, false, codec.PackHeartbeat(false))
	if n != 1 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("部分接纳应保留成功数及错误，实际 %d %v", n, err)
	}
}

// 测试方保留一份。接管、拒绝、未命中、停服都必须恰好归还一份。
func TestDelegateOwnership(t *testing.T) {
	var calls int
	p := provider{New(Options{Hooks: Hooks{
		Push: func(_ context.Context, _ oneway.Session, id int64, _ bool, _ []byte) (bool, error) {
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
	p.state.Store(uint32(membership.Work))
	for i, want := range []error{nil, transport.ErrInvalidMessage, transport.ErrNotFoundSession, net.ErrClosed} {
		if i == 3 {
			p.state.Store(uint32(membership.Shut))
		}
		b := buffer.Wrap([]byte("body"))
		b.Share(2)
		err := p.Push(t.Context(), oneway.Conn, int64(i+1), false, b)
		if !errors.Is(err, want) || !b.Resize(4) {
			t.Fatal(i, err)
		}
		b.Release()
	}
	if calls != 3 {
		t.Fatal("关闭后仍调用委托")
	}
}
