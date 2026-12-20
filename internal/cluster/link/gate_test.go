package link

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/protocol/bon"
)

type gateSink struct {
	drpc.GateProvider
	f         fixture
	t         *testing.T
	pushes    atomic.Int32
	reject    bool
	ackUnbind chan func()
	id        string
}

func (g *gateSink) Bind(ctx context.Context, cid, uid int64) error {
	if cid != 9 {
		return transport.ErrNotFoundSession
	}
	return g.f.l.BindGate(ctx, uid, g.id)
}

func (g *gateSink) Subscribe(_ context.Context, kind drpc.Session, ids []int64, topic string) error {
	if kind != drpc.Conn || len(ids) != 1 || ids[0] != 9 || topic != "news" {
		return transport.ErrNotFoundSession
	}
	return nil
}

func (g *gateSink) check(b *buffer.Buffer) {
	defer b.Release()
	route, seq, data, err := g.f.codec.ExtractMessage(b)
	var msg string
	if err != nil || route != 7 || seq != 13 || bon.Unmarshal(data, &msg) != nil || msg != "confirmed" {
		g.t.Error("客户端包头或正文损坏", route, seq, err)
	}
}

func (g *gateSink) Push(_ context.Context, kind drpc.Session, id int64, _ bool, b *buffer.Buffer) error {
	g.check(b)
	g.pushes.Add(1)
	if g.reject {
		return transport.ErrNotFoundSession
	}
	return nil
}

func (g *gateSink) Unbind(context.Context, int64) error {
	(<-g.ackUnbind)()
	return nil
}

func (g *gateSink) Broadcast(_ context.Context, _ drpc.Session, _ bool, b *buffer.Buffer) (int64, error) {
	g.check(b)
	return 3, nil
}

func (g *gateSink) Publish(_ context.Context, _ string, _ bool, b *buffer.Buffer) (int64, error) {
	g.check(b)
	return 4, nil
}

func (g *gateSink) Stat(context.Context, drpc.Session) (int64, error) { return 7, nil }

func (f fixture) gate(t *testing.T, id string, reject bool) *gateSink {
	t.Helper()
	sink := &gateSink{f: f, t: t, id: id, reject: reject, ackUnbind: make(chan func(), 1)}
	s, err := drpc.ListenGate("127.0.0.1:0", drpc.QueueOptions{}, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	f.register(t, "gate", id, s.Endpoint())
	return sink
}

func TestGateSharedWatch(t *testing.T) {
	f := setup(t)
	f.gate(t, "a", false)
	f.gate(t, "b", false)
	open := func(id string) *Gates {
		g, err := OpenGates(f.ctx, f.r, f.l, ClientOptions(drpc.Node, id, false), f.codec)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { g.Close() })
		return g
	}
	first, second := open("n1"), open("n2")
	if err := first.BindGate(f.ctx, "a", 9, 42); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { id, _ := second.owners.Load(int64(42)); return id == "a" })
	if err := first.BindGate(f.ctx, "b", 19, 42); !errors.Is(err, transport.ErrNotFoundSession) {
		t.Fatal("绑定拒绝被掩盖", err)
	}
	if id, err := first.LocateGate(f.ctx, 42); err != nil || id != "a" {
		t.Fatal("拒绝后覆盖了已有绑定", id, err)
	}
	first.Close()
	if err := second.Subscription(f.ctx, drpc.Conn, "a", []int64{9}, "news", true); err != nil {
		t.Fatal(err)
	}
	if err := f.l.BindGate(f.ctx, 42, "b"); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { id, _ := second.owners.Load(int64(42)); return id == "b" })
	if id, _ := first.owners.Load(int64(42)); id != "a" {
		t.Fatal("已关闭的 Link 仍在处理位置事件", id)
	}
}

func TestGateRelocation(t *testing.T) {
	f := setup(t)
	old := f.gate(t, "old", true)
	next := f.gate(t, "new", false)
	if err := f.l.BindGate(f.ctx, 42, "new"); err != nil {
		t.Fatal(err)
	}
	g, err := OpenGates(f.ctx, f.r, f.l, ClientOptions(drpc.Node, "n", false), f.codec)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data, err := bon.Marshal("confirmed")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{7, 13, data}
	target := Target{Kind: drpc.User, ID: 42}
	change := func(id string, typ locator.EventType) {
		g.changed(&locator.Event{UID: 42, InsID: id, Type: typ})
	}
	change("old", locator.BindGate)
	if err = g.Push(f.ctx, target, m, false, true); err != nil || old.pushes.Load() != 1 || next.pushes.Load() != 1 {
		t.Fatal("换址没有恰好补投一次", err)
	}
	// 已成功解绑旧 Gate 的回执和广播可能晚于新绑定到达。
	change("old", locator.BindGate)
	old.ackUnbind <- func() { change("new", locator.BindGate) }
	if err = g.UnbindGate(f.ctx, 42); err != nil {
		t.Fatal(err)
	}
	change("old", locator.UnbindGate)
	if id, ok := g.owners.Load(int64(42)); !ok || id != "new" {
		t.Fatal("旧通知误删新位置", id)
	}
	if err = g.Push(f.ctx, Target{drpc.User, "old", 42}, m, false, true); !errors.Is(err, transport.ErrNotFoundSession) {
		t.Fatal("直达请求不应改派", err)
	}
	if err = f.l.BindGate(f.ctx, 42, "old"); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { id, _ := g.owners.Load(int64(42)); return id == "old" })
	if err = g.Push(f.ctx, target, m, false, true); !errors.Is(err, transport.ErrNotFoundSession) || old.pushes.Load() != 3 || next.pushes.Load() != 1 {
		t.Fatal("同址拒绝被掩盖或重投", err)
	}
}

func TestGateFanout(t *testing.T) {
	f := setup(t)
	old := f.gate(t, "old", true)
	next := f.gate(t, "new", false)
	if err := f.l.BindGate(f.ctx, 42, "new"); err != nil {
		t.Fatal(err)
	}
	g, err := OpenGates(f.ctx, f.r, f.l, ClientOptions(drpc.Node, "n", false), f.codec)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data, err := bon.Marshal("confirmed")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{7, 13, data}
	g.changed(&locator.Event{UID: 42, InsID: "old", Type: locator.BindGate})
	g.changed(&locator.Event{UID: 43, InsID: "new", Type: locator.BindGate})
	if n, err := g.Multicast(f.ctx, drpc.User, "", []int64{42, 43}, m, false, true); err != nil || n != 2 || old.pushes.Load() != 1 || next.pushes.Load() != 2 {
		t.Fatal("组播", n, err)
	}
	if n, err := g.Broadcast(f.ctx, drpc.User, m, false, true); err != nil || n != 6 {
		t.Fatal("广播", n, err)
	}
	if n, err := g.Publish(f.ctx, "test", m, false, true); err != nil || n != 8 {
		t.Fatal("发布", n, err)
	}
	if n, err := g.Stat(f.ctx, drpc.User); err != nil || n != 14 {
		t.Fatal("统计", n, err)
	}
}

// 真实 TCP 只读首帧前缀，等调用超时再读取余下正文。迟到拒绝不能触发补发。
func TestPushDeadlineWhilePeerPaused(t *testing.T) {
	f := setup(t)
	l := listen(t)
	f.register(t, "gate", "a", "drpc://"+l.Addr().String())
	if err := f.l.BindGate(f.ctx, 42, "a"); err != nil {
		t.Fatal(err)
	}
	opts := ClientOptions(drpc.Node, "n", false)
	opts.ConnNum = 1
	opts.CallTimeout = 250 * time.Millisecond
	g, err := OpenGates(f.ctx, f.r, f.l, opts, f.codec)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data := bytes.Repeat([]byte("payload!"), 768<<10)
	target := Target{Kind: drpc.User, ID: 42}
	result := make(chan error, 1)
	go func() { result <- g.Push(f.ctx, target, Message{7, 13, data}, false, true) }()
	c, r := handshake(t, l)
	reply := func(cmd drpc.Command, seq uint64, code drpc.Code) {
		t.Helper()
		b := drpc.EncodeStatus(cmd, seq, code)
		defer b.Release()
		if _, err := c.Write(b.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	reply(drpc.Handshake, 1, drpc.OK)
	if _, err = r.Peek(5); err != nil {
		t.Fatal(err)
	}
	if err = <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	read := func(want []byte) uint64 {
		t.Helper()
		frame, err := drpc.Read(r)
		if err != nil || frame.Command != drpc.Push || frame.Seq == 0 {
			t.Fatal(frame.Command, err)
		}
		defer frame.Body.Release()
		kind, id, _, err := drpc.DecodePush(frame.Body)
		if err != nil || kind != drpc.User || id != 42 {
			t.Fatal(kind, id, err)
		}
		route, seq, body, err := f.codec.ExtractMessage(frame.Body)
		if err != nil || route != 7 || seq != 13 || !bytes.Equal(body, want) {
			t.Fatal("推送帧损坏或重复投递", len(body), err)
		}
		return frame.Seq
	}
	first := read(data)
	go func() { result <- g.Push(f.ctx, target, Message{7, 13, []byte("next")}, false, true) }()
	second := read([]byte("next"))
	reply(drpc.Push, first, drpc.NotFoundSession)
	reply(drpc.Push, second, drpc.OK)
	if err = <-result; err != nil || first == second {
		t.Fatal("回执串配", err)
	}
}
