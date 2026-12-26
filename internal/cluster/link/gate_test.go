package link

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/gatecmd"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/protocol/bon"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type gateSink struct {
	f      fixture
	t      *testing.T
	pushes atomic.Int32
	reject bool
	id     string
}

func (g *gateSink) Bind(ctx context.Context, cid, uid int64) error {
	if cid != 9 {
		return transport.ErrNotFoundSession
	}
	return g.f.l.BindGate(ctx, uid, g.id)
}

func (g *gateSink) Subscribe(_ context.Context, kind oneway.Session, ids []int64, topic string) error {
	if kind != oneway.Conn || len(ids) != 1 || ids[0] != 9 || topic != "news" {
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

func (g *gateSink) Push(_ context.Context, kind oneway.Session, id int64, _ bool, b *buffer.Buffer) error {
	g.check(b)
	g.pushes.Add(1)
	if g.reject {
		return transport.ErrNotFoundSession
	}
	return nil
}

func (g *gateSink) Broadcast(_ context.Context, _ oneway.Session, _ bool, b *buffer.Buffer) (int64, error) {
	g.check(b)
	return 3, nil
}

func (g *gateSink) Publish(_ context.Context, channel string, _ bool, b *buffer.Buffer) (int64, error) {
	g.check(b)
	if g.reject && channel == "partial" {
		return 0, transport.ErrUnknownError
	}
	return 4, nil
}

// 旧 ID 的目录快照仍指向已换代的地址。两次本地提交均可成功，旧目标在握手时异步失败。
func TestGateRejectsStaleTargetAtSameAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	codec := linkCodec(t)
	got := make(chan int64, 2)
	server, err := oneway.Prepare("127.0.0.1:0", "new", oneway.GateReceiver, codec, func(_ string, _ oneway.Direction, f oneway.Frame) {
		f.Body.Release()
		got <- f.Target
	})
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	defer server.Close()
	g := &Gates{codec: codec}
	g.sender = testSender(t, "sender", oneway.NodeToGate, codec, 1)
	defer g.sender.Close()
	failures := make(chan string, 2)
	g.sender.OnFailure = func(reason string) { failures <- reason }
	g.updateMembers([]*membership.Member{
		{ID: "old", Endpoint: server.Endpoint()},
		{ID: "new", Endpoint: server.Endpoint()},
	})
	for i, id := range []string{"old", "new"} {
		if err := g.Push(ctx, Target{Kind: oneway.User, GID: id, ID: int64(i + 1)}, Message{Route: 1}, false, false); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case reason := <-failures:
		if reason != "send_discarded" {
			t.Fatal("握手拒绝应记入未写入的已接纳帧", reason)
		}
	case <-ctx.Done():
		t.Fatal("未观察到旧目标异步失败")
	}
	select {
	case id := <-got:
		if id != 2 {
			t.Fatal("误投旧实例消息", id)
		}
	case <-ctx.Done():
		t.Fatal("旧目标影响了新实例的独立投递")
	}
}

// 旧 Gate 卡在握手且队列已满，广播仍需把同一份 BON 正文交给健康 Gate。
func TestBroadcastIsolatesFullGate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	slow := listen(t)
	codec := linkCodec(t)
	delivered := make(chan string, 1)
	server, err := oneway.Prepare("127.0.0.1:0", "fast", oneway.GateReceiver, codec, func(_ string, _ oneway.Direction, fr oneway.Frame) {
		defer fr.Body.Release()
		r, q, b, err := codec.ExtractMessage(fr.Body)
		var text string
		if err != nil || r != 7 || q != 13 || fr.Cmd != oneway.Broadcast || fr.Kind != oneway.User || bon.Unmarshal(b, &text) != nil {
			t.Error("广播帧损坏", err)
		}
		delivered <- text
	})
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	defer server.Close()
	g := &Gates{codec: codec}
	g.sender = testSender(t, "sender", oneway.NodeToGate, codec, 1)
	defer g.sender.Close()
	var rejected, discarded atomic.Int32
	g.sender.OnFailure = func(reason string) {
		switch reason {
		case "send_rejected":
			rejected.Add(1)
		case "send_discarded":
			discarded.Add(1)
		default:
			t.Errorf("意外失败分类 %s", reason)
		}
	}
	g.updateMembers([]*membership.Member{
		{ID: "slow", Endpoint: "oneway://" + slow.Addr().String(), Kind: "gate", State: "work"},
		{ID: "fast", Endpoint: server.Endpoint(), Kind: "gate", State: "busy"},
	})
	msg, err := bon.Marshal("shared")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{Route: 7, Seq: 13, Data: msg}
	budget, err := oneway.NewBudget(1, codec.BufferBytes(), oneway.NodeToGate)
	if err != nil {
		t.Fatal(err)
	}
	for range budget.FramesPerSlot {
		if err := g.Push(ctx, Target{Kind: oneway.Conn, GID: "slow", ID: 9}, m, false, false); err != nil {
			t.Fatal(err)
		}
	}
	accept(t, slow)
	if count, err := g.Broadcast(ctx, oneway.User, m, false, false); count != 0 || !errors.Is(err, oneway.ErrFull) || rejected.Load() != 1 {
		t.Fatal("未准确报告满载目标", count, err, rejected.Load())
	}
	select {
	case text := <-delivered:
		if text != "shared" {
			t.Fatal(text)
		}
	case <-ctx.Done():
		t.Fatal("慢目标阻塞了健康 Gate")
	}
	g.sender.Close()
	if int(discarded.Load()) != budget.FramesPerSlot || rejected.Load() != 1 {
		t.Fatalf("已接纳后丢弃 %d，未接纳 %d", discarded.Load(), rejected.Load())
	}
}

func (f fixture) gate(t *testing.T, id string, reject bool) *gateSink {
	t.Helper()
	sink := &gateSink{f: f, t: t, id: id, reject: reject}
	s, err := oneway.Prepare("127.0.0.1:0", id, oneway.GateReceiver, f.codec, func(_ string, _ oneway.Direction, fr oneway.Frame) {
		if fr.Cmd != oneway.Push {
			t.Errorf("意外数据投递 %d", fr.Cmd)
		}
		_ = sink.Push(f.ctx, fr.Kind, fr.Target, fr.Disconnect, fr.Body)
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	t.Cleanup(func() { s.Close() })
	f.register(t, "gate", id, s.Endpoint())
	f.commands.Serve(t, id, (&commandSink{gate: sink}).register)
	return sink
}

func TestGateSharedWatch(t *testing.T) {
	f := setup(t)
	f.gate(t, "a", false)
	f.gate(t, "b", false)
	open := func(id string) *Gates {
		g, err := OpenGates(f.ctx, f.r, f.l, f.options(id, oneway.NodeToGate), f.commands.Client)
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
	if err := second.Subscription(f.ctx, oneway.Conn, "a", []int64{9}, "news", true); err != nil {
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
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("n", oneway.NodeToGate), f.commands.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data, err := bon.Marshal("confirmed")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{Route: 7, Seq: 13, Data: data}
	target := Target{Kind: oneway.User, ID: 42}
	change := func(id string, typ locator.EventType) {
		g.changed(&locator.Event{UID: 42, InsID: id, Type: typ})
	}
	change("old", locator.BindGate)
	if err = g.Push(f.ctx, target, m, false, true); err != nil || old.pushes.Load() != 1 || next.pushes.Load() != 1 {
		t.Fatal("换址没有恰好补投一次", err)
	}
	// 旧 Gate 的解绑通知晚于新位置到达。
	change("new", locator.BindGate)
	change("old", locator.UnbindGate)
	if id, ok := g.owners.Load(int64(42)); !ok || id != "new" {
		t.Fatal("旧通知误删新位置", id)
	}
	if err = g.Push(f.ctx, Target{oneway.User, "old", 42}, m, false, true); !errors.Is(err, transport.ErrNotFoundSession) {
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
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("n", oneway.NodeToGate), f.commands.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data, err := bon.Marshal("confirmed")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{Route: 7, Seq: 13, Data: data}
	g.changed(&locator.Event{UID: 42, InsID: "old", Type: locator.BindGate})
	g.changed(&locator.Event{UID: 43, InsID: "new", Type: locator.BindGate})
	if n, err := g.Multicast(f.ctx, oneway.User, "", []int64{42, 43, 42}, m, false, true); err != nil || n != 2 || old.pushes.Load() != 1 || next.pushes.Load() != 2 {
		t.Fatal("组播", n, err)
	}
	if n, err := g.Broadcast(f.ctx, oneway.User, m, false, true); err != nil || n != 6 {
		t.Fatal("广播", n, err)
	}
	if n, err := g.Publish(f.ctx, "test", m, false, true); err != nil || n != 8 {
		t.Fatal("发布", n, err)
	}
	if n, err := g.Publish(f.ctx, "partial", m, false, true); n != 4 || !errors.Is(err, transport.ErrUnknownError) {
		t.Fatal("单 Gate 失败不得取消其他目标或掩盖失败", n, err)
	}

}

// 联合登记只提供 Unary 地址。用不同于通信角色的服务名验证确认扇出不依赖单向表。
func TestConfirmedFanoutWithoutOneWayEndpoints(t *testing.T) {
	f := setup(t)
	cfg := discovery.EtcdConfig{Endpoints: []string{os.Getenv("TX_REGISTRY_DEDICATED_ETCD")}, Prefix: f.prefix, LeaseTTL: 10 * time.Second}
	rt, err := discovery.NewRuntime(f.ctx, cfg, "app", discovery.Instance{Services: []string{"front", "gate"}, Status: discovery.StatusStarting})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(f.ctx)
	d := rt.Directory()
	if err := d.Replace([]discovery.Instance{rt.Instance()}); err != nil {
		t.Fatal(err)
	}
	entry := func(id, service, kind string, state membership.State) discovery.Publication {
		sink := &gateSink{f: f, t: t, id: id, reject: id == "b"}
		host := f.commands.Serve(t, id, (&commandSink{gate: sink}).register)
		return discovery.Publication{
			Instance: discovery.Instance{ID: id, ProcessID: rt.Identity().InstanceID, Services: []string{service}, Endpoint: host},
			Member:   membership.Member{ID: id, Kind: kind, State: state.String()},
		}
	}
	if _, _, err := rt.Publish(f.ctx, []discovery.Publication{
		entry("a", "front", "gate", membership.Work),
		entry("b", "front", "gate", membership.Busy),
		entry("c", "gate", "node", membership.Work),
		entry("d", "front", "gate", membership.Hang),
	}); err != nil {
		t.Fatal(err)
	}
	r := membership.Managed(d, nil)
	defer r.Close()
	pool := rpc.NewClient(d)
	defer pool.Close(f.ctx)
	g, err := OpenGates(f.ctx, r, f.l, f.options("sender", oneway.NodeToGate), pool.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data, err := bon.Marshal("confirmed")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{Route: 7, Seq: 13, Data: data}
	if err := g.Push(f.ctx, Target{Kind: oneway.User, GID: "a", ID: 42}, m, false, true); err != nil {
		t.Fatal(err)
	}
	if n, err := g.Broadcast(f.ctx, oneway.User, m, false, true); n != 6 || err != nil {
		t.Fatal("确认广播应覆盖 Work 与 Busy", n, err)
	}
	if n, err := g.Publish(f.ctx, "partial", m, false, true); n != 4 || !errors.Is(err, transport.ErrUnknownError) {
		t.Fatal("确认发布丢失部分成功或错误", n, err)
	}
	a, _ := d.LookupInstance("a")
	b, _ := d.LookupInstance("b")
	b.Status = discovery.StatusDraining
	if err := d.Replace([]discovery.Instance{a, b}); err != nil {
		t.Fatal(err)
	}
	if n, err := g.Publish(f.ctx, "news", m, false, true); n != 4 || err != nil {
		t.Fatal("排水中的 Gate 不得加入新扇出", n, err)
	}
	a.Endpoint = ""
	if err := d.Replace([]discovery.Instance{a}); err != nil {
		t.Fatal(err)
	}
	if n, err := g.Publish(f.ctx, "news", m, false, true); n != 0 || err != nil {
		t.Fatal("无 Unary 端点的 Gate 不得加入确认扇出", n, err)
	}
	if err := d.Replace(nil); err != nil {
		t.Fatal(err)
	}
	if n, err := g.Broadcast(f.ctx, oneway.User, m, false, true); n != 0 || err != nil {
		t.Fatal("有效空目录", n, err)
	}
	d.Invalidate()
	if n, err := g.Broadcast(f.ctx, oneway.User, m, false, true); n != 0 || !errors.Is(err, membership.ErrDirectoryUnavailable) {
		t.Fatal("目录失效误判为有效空目录", n, err)
	}
}

// 使用真实 Unary 监听，Gate 的委托结果仍由测试目标决定。
type commandSink struct {
	gatecmd.UnimplementedCommandsServer
	gate    *gateSink
	push    func(context.Context, *gatecmd.Unicast) error
	publish func(context.Context, *gatecmd.Batch) (int64, error)
}

func (s *commandSink) register(r grpc.ServiceRegistrar) error {
	gatecmd.RegisterCommandsServer(r, s)
	return nil
}

func (s *commandSink) Bind(ctx context.Context, r *gatecmd.Binding) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, gatecmd.Failure(0, s.gate.Bind(ctx, r.Cid, r.Uid))
}
func (s *commandSink) Subscribe(ctx context.Context, r *gatecmd.Subscription) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, gatecmd.Failure(0, s.gate.Subscribe(ctx, oneway.Session(r.Kind), r.Ids, r.Channel))
}
func (s *commandSink) Push(ctx context.Context, r *gatecmd.Unicast) (*emptypb.Empty, error) {
	if s.push != nil {
		return &emptypb.Empty{}, s.push(ctx, r)
	}
	return &emptypb.Empty{}, gatecmd.Failure(0, s.gate.Push(ctx, oneway.Session(r.Kind), r.Id, r.Disconnect, buffer.Wrap(r.Frame)))
}
func (s *commandSink) Broadcast(ctx context.Context, r *gatecmd.Batch) (*gatecmd.Receipt, error) {
	n, err := s.gate.Broadcast(ctx, oneway.Session(r.Kind), r.Disconnect, buffer.Wrap(r.Frame))
	return &gatecmd.Receipt{Accepted: n}, gatecmd.Failure(n, err)
}
func (s *commandSink) Publish(ctx context.Context, r *gatecmd.Batch) (*gatecmd.Receipt, error) {
	var n int64
	var err error
	if s.publish != nil {
		n, err = s.publish(ctx, r)
	} else {
		n, err = s.gate.Publish(ctx, r.Channel, r.Disconnect, buffer.Wrap(r.Frame))
	}
	return &gatecmd.Receipt{Accepted: n}, gatecmd.Failure(n, err)
}

// 首次请求已交给对端。超时和迟到的缺失回执都不能触发换址补发，也不能串入下次调用。
func TestPushDeadlineWhilePeerPaused(t *testing.T) {
	f := setup(t)
	// 保留 6 MiB 确认单播。单向通道按一个槽校验最大合法整帧。
	var err error
	f.codec, err = packet.NewClientCodec(6 << 20)
	if err != nil {
		t.Fatal(err)
	}
	opts := f.options("sender", oneway.NodeToGate)
	opts.Connections = 1
	first := bytes.Repeat([]byte("payload!"), 768<<10)
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	sink := &commandSink{push: func(ctx context.Context, r *gatecmd.Unicast) error {
		b := buffer.Wrap(r.Frame)
		defer b.Release()
		n := calls.Add(1)
		if n == 1 {
			close(started)
			defer close(finished)
			select {
			case <-release:
			case <-f.ctx.Done():
				return f.ctx.Err()
			}
		}
		route, seq, data, err := f.codec.ExtractMessage(b)
		want := first
		if n == 2 {
			want = []byte("next")
		}
		if r.Id != 42 || r.Kind != gatecmd.Kind_USER || route != 7 || seq != 13 || err != nil || !bytes.Equal(data, want) {
			t.Error("超时后正文损坏或重复提交", n, err)
		}
		if n == 1 {
			return gatecmd.Failure(0, transport.ErrNotFoundSession)
		}
		return nil
	}}
	f.commands.Serve(t, "a", sink.register, grpc.MaxRecvMsgSize(8<<20))
	g, err := OpenGates(f.ctx, f.r, f.l, opts, f.commands.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	g.owners.Store(int64(42), "a")
	target := Target{Kind: oneway.User, ID: 42}
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	go func() { result <- g.Push(ctx, target, Message{Route: 7, Seq: 13, Data: first}, false, true) }()
	select {
	case <-started:
	case e := <-result:
		t.Fatal("对端未收到请求", e)
	}
	if err = <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err = g.Push(f.ctx, target, Message{Route: 7, Seq: 13, Data: []byte("next")}, false, true); err != nil {
		t.Fatal(err)
	}
	close(release)
	<-finished
	if calls.Load() != 2 {
		t.Fatal("超时请求被重发", calls.Load())
	}
}

// 结果未知以及未携带 Gate 回执的 NotFound 都不能触发重定位。
func TestNoRelocationWithoutExplicitMissingReceipt(t *testing.T) {
	f := setup(t)
	next := f.gate(t, "new", false)
	if err := f.l.BindGate(f.ctx, 42, "new"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	f.commands.Serve(t, "old", (&commandSink{push: func(context.Context, *gatecmd.Unicast) error {
		switch calls.Add(1) {
		case 1:
			return status.Error(codes.NotFound, "not found session")
		case 2:
			return status.Error(codes.Unavailable, "reply lost")
		default:
			return gatecmd.Failure(0, errors.Join(transport.ErrNotFoundSession, transport.ErrUnknownError))
		}
	}}).register)
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("n", oneway.NodeToGate), f.commands.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	for range 3 {
		g.owners.Store(int64(42), "old")
		if err := g.Push(f.ctx, Target{Kind: oneway.User, ID: 42}, Message{Route: 7}, false, true); err == nil || errors.Is(err, transport.ErrNotFoundSession) {
			t.Fatal("模糊错误被当作明确零接纳", err)
		}
	}
	if calls.Load() != 3 || next.pushes.Load() != 0 {
		t.Fatal("意外重投", calls.Load(), next.pushes.Load())
	}
}

// 已排水目标退出新扇出。慢目标耗尽本次预算，健康目标仍然交付，拒绝目标保留已知部分。
func TestPublishIsolatesDrainingFailedAndSlowGates(t *testing.T) {
	f := setup(t)
	var drained atomic.Int32
	for id, state := range map[string]string{"healthy": "busy", "failed": "work", "slow": "work", "drained": "hang"} {
		m := f.register(t, "gate", id, "oneway://127.0.0.1:1")
		m.State = state
		if err := f.r.Register(f.ctx, m); err != nil {
			t.Fatal(err)
		}
		f.commands.Serve(t, id, (&commandSink{publish: func(ctx context.Context, _ *gatecmd.Batch) (int64, error) {
			switch id {
			case "healthy":
				return 4, nil
			case "failed":
				return 2, transport.ErrUnknownError
			case "slow":
				<-ctx.Done()
				return 0, ctx.Err()
			default:
				drained.Add(1)
				return 0, nil
			}
		}}).register)
	}
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("sender", oneway.NodeToGate), f.commands.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	n, err := g.Publish(ctx, "news", Message{Route: 7}, false, true)
	if n != 6 || !errors.Is(err, transport.ErrUnknownError) || !errors.Is(err, context.DeadlineExceeded) || drained.Load() != 0 {
		t.Fatal("扇出结果或排水隔离不符", n, err, drained.Load())
	}
}

func TestUnconfirmedPushUsesOnlyDataChannel(t *testing.T) {
	f := setup(t)
	sink := f.gate(t, "dest", false)
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("sender", oneway.NodeToGate), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	data, err := bon.Marshal("confirmed")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{Route: 7, Seq: 13, Data: data}
	if _, err = g.Broadcast(f.ctx, oneway.User, m, false, true); !errors.Is(err, ErrRPCClientRequired) {
		t.Fatal("确认投递缺少直接授权", err)
	}
	g.owners.Store(int64(42), "dest")
	if n, err := g.Multicast(f.ctx, oneway.User, "", []int64{42, 42}, m, false, false); n != 0 || err != nil {
		t.Fatal("单向提交不能承诺接纳数", n, err)
	}
	f.wait(t, func() bool { return sink.pushes.Load() == 1 })
}

// 单向频道按一个字节记录长度，直接组播按两个字节记录人数。切换确认方式不能改变可发送范围。
func TestGateCommandSizeLimits(t *testing.T) {
	f := setup(t)
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("sender", oneway.NodeToGate), f.commands.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	channel := string(make([]byte, 256))
	targets := make([]int64, 1<<16)
	for i := range targets {
		targets[i] = int64(i + 1)
	}
	for _, ack := range []bool{false, true} {
		if _, err := g.Publish(t.Context(), channel, Message{}, false, ack); err != transport.ErrInvalidArgument {
			t.Errorf("发布越界频道 ack=%t err=%v", ack, err)
		}
		if _, err := g.Multicast(t.Context(), oneway.Conn, "dest", targets, Message{}, false, ack); err != transport.ErrInvalidArgument {
			t.Errorf("直接组播越界 ack=%t err=%v", ack, err)
		}
	}
	if err := g.Subscription(t.Context(), oneway.Conn, "dest", []int64{1}, channel, true); err != transport.ErrInvalidArgument {
		t.Errorf("订阅越界频道 err=%v", err)
	}
	if err := g.Subscription(t.Context(), oneway.Conn, "dest", targets, "news", false); err != transport.ErrInvalidArgument {
		t.Errorf("退订越界 err=%v", err)
	}
}

// 扇出前的共享封包失败只拒绝了一次提交，不能按用户数或 Gate 数放大。
func TestUnconfirmedPackRejection(t *testing.T) {
	codec := linkCodec(t)
	g := &Gates{codec: codec}
	g.sender = testSender(t, "sender", oneway.NodeToGate, codec, 1)
	g.updateMembers([]*membership.Member{
		{ID: "a", Endpoint: "oneway://127.0.0.1:1", Kind: "gate", State: "work"},
		{ID: "b", Endpoint: "oneway://127.0.0.1:2", Kind: "gate", State: "work"},
	})
	var rejected int
	g.sender.OnFailure = func(reason string) {
		if reason != "send_rejected" {
			t.Errorf("封包失败被归入 %s", reason)
		}
		rejected++
	}
	ctx := t.Context()
	m := Message{Route: 1, Data: make([]byte, codec.BufferBytes()+1)}
	check := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, transport.ErrMessageTooLarge) || rejected != 1 {
			t.Errorf("%s err=%v 拒绝次数=%d", name, err, rejected)
		}
		rejected = 0
	}
	check("单播", g.Push(ctx, Target{Kind: oneway.Conn, GID: "a", ID: 7}, m, false, false))
	_, err := g.Multicast(ctx, oneway.User, "", []int64{7, 8}, m, false, false)
	check("间接组播", err)
	_, err = g.Broadcast(ctx, oneway.Conn, m, false, false)
	check("广播", err)
	_, err = g.Publish(ctx, "news", m, false, false)
	check("频道发布", err)
}
