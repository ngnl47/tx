package node

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/protocol/bon"
)

// 测试保留第二份所有权。归还恰好一份后，连续帧才可再次独占改写。
func checkReleased(t *testing.T, b *buffer.Buffer) {
	t.Helper()
	if !b.Resize(b.Len()) {
		t.Fatal("接收帧未归还或重复归还")
	}
	b.Release()
}

func TestNodeMessageFailures(t *testing.T) {
	f := setup(t)
	failures := make(chan string, 8)
	f.Failure = func(reason string) { failures <- reason }
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.AddRouteHandler(1, func(Context) { t.Error("拒绝帧进入了 Router") }, RouteOptions{Stateful: true}))
	check(t, n.Start(f.ctx))
	check(t, n.Nodes().BindNode(f.ctx, 43, f.Name, "other"))
	for _, tc := range []struct {
		reason string
		uid    int64
		want   error
	}{
		{"unpack", 42, transport.ErrInvalidMessage},
		{"route", 42, nil},
		{"uid", 0, transport.ErrInvalidArgument},
		{"locate", 42, link.ErrNotFoundUserLocation},
		{"session", 43, transport.ErrNotFoundSession},
		{"shutdown", 42, ErrNodeShutdown},
	} {
		var b *buffer.Buffer
		if tc.reason == "unpack" {
			b = buffer.Wrap([]byte{0})
		} else {
			route := int32(1)
			if tc.reason == "route" {
				route = 2
			}
			var err error
			b, err = (link.Message{Route: route}).Pack(f.Codec)
			check(t, err)
		}
		if tc.reason == "shutdown" {
			check(t, n.Close())
		}
		b.Share(2)
		err := (provider{n}).Deliver(f.ctx, "gate", "", 9, tc.uid, b)
		if got := wait(t, failures); err != tc.want || got != tc.reason || len(failures) != 0 {
			t.Fatal(tc.reason, got, err)
		}
		checkReleased(t, b)
	}
}

func TestNodeEnqueueShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLocal(t)
		n.opts.Codec = testCodec(t)
		var reason string
		n.opts.Failure = func(s string) { reason = s }
		check(t, n.AddRouteHandler(1, func(Context) {}, RouteOptions{}))
		n.queue = make(chan *request)
		startLocal(t, n)
		b, err := (link.Message{Route: 1}).Pack(n.opts.Codec)
		check(t, err)
		b.Share(2)
		result := make(chan error, 1)
		go func() { result <- (provider{n}).Deliver(t.Context(), "gate", "", 9, 42, b) }()
		synctest.Wait()
		check(t, n.Close())
		if err := <-result; err != ErrNodeShutdown || reason != "enqueue" {
			t.Fatal(err, reason)
		}
		checkReleased(t, b)
	})
}

// 第一个请求执行中，第二个排队，第三个被拒。另一实例仍能执行。
// 停止时只有第二个走 Discard，所有请求由最终持有者各收尾一次。
func TestRequestHandoff(t *testing.T) {
	n := newLocal(t)
	n.opts.Codec = testCodec(t)
	n.queue = make(chan *request, 1)
	var posts [5]atomic.Int32
	n.opts.PostRoute = func(c Context) { posts[c.Seq()].Add(1) }
	entered, resume, other := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var routerEnd, actorEnd, discarded atomic.Int32
	k := localKind(t, n, "role", 1, func(c Context, _ any) ([]byte, error) {
		c.Defer(func() { actorEnd.Add(1) })
		switch c.Seq() {
		case 1:
			close(entered)
			<-resume
		case 4:
			close(other)
		default:
			t.Error("不应开工", c.Seq())
		}
		return nil, nil
	})
	check(t, k.Expose(1, ActorRoute{
		Handler: func(c Context) {
			c.Defer(func() { routerEnd.Add(1) })
			if err := c.Next(); err != nil {
				if err != ErrActorMailboxFull || c.Seq() != 3 || c.UID() != 42 || c.Actor() != nil {
					t.Error("拒绝后未保留原始请求", err)
				}
			}
		},
		Discard: func(c Context) {
			if c.Seq() != 2 || c.Actor().ID() != 42 {
				t.Error("丢弃了错误的请求")
			}
			discarded.Add(1)
		},
	}))
	startLocal(t, n)
	a := activate(t, k, 42)
	activate(t, k, 43)
	send := func(seq int32, uid int64) *buffer.Buffer {
		b, err := (link.Message{Route: 1, Seq: seq}).Pack(n.opts.Codec)
		check(t, err)
		b.Share(2)
		check(t, (provider{n}).Deliver(t.Context(), "gate", "", 9, uid, b))
		r := <-n.queue
		n.handle(r, r.entry.handler)
		return b
	}
	first := send(1, 42)
	wait(t, entered)
	second := send(2, 42)
	checkReleased(t, send(3, 42))
	fourth := send(4, 43)
	wait(t, other)
	a.RequestStop()
	release()
	check(t, n.Close())
	for _, b := range []*buffer.Buffer{first, second, fourth} {
		checkReleased(t, b)
	}
	if routerEnd.Load() != 1 || actorEnd.Load() != 2 || discarded.Load() != 1 {
		t.Fatal("收尾归属错误", routerEnd.Load(), actorEnd.Load(), discarded.Load())
	}
	for i := 1; i <= 4; i++ {
		if posts[i].Load() != 1 {
			t.Fatal("重复或遗漏 PostRoute", i)
		}
	}
}

// Router 在 Close 后仍可能处理已收到的帧。Hang 时保留已开工的回复，Shut 后不再尝试新投递。
func TestLateReply(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	result := make(chan error, 1)
	check(t, n.AddRouteHandler(7, func(c Context) {
		close(entered)
		<-resume
		result <- c.Response(nil)
	}, RouteOptions{}))
	check(t, n.Start(f.ctx))
	b, err := (link.Message{Route: 7}).Pack(f.Codec)
	check(t, err)
	check(t, (provider{n}).Deliver(context.Background(), "missing", "", 9, 42, b))
	wait(t, entered)
	check(t, n.Close())
	if n.State() != drpc.Shut {
		t.Fatal(n.State())
	}
	release()
	if err := wait(t, result); err != ErrNodeShutdown {
		t.Fatal("Shut 后仍在寻址", err)
	}
}

type replySink struct {
	drpc.GateProvider
	sent chan *buffer.Buffer
}

func (g *replySink) Push(_ context.Context, kind drpc.Session, id int64, disconnect bool, b *buffer.Buffer) error {
	if kind != drpc.Conn || id != 9 || disconnect {
		b.Release()
		return transport.ErrInvalidArgument
	}
	g.sent <- b
	return nil
}

// 真实 Link/DRPC 验证公开路由只查已有实例，Gate 按玩家绑定、内部 Tell 按实体 ID 寻址。
func TestNodeStaticDispatch(t *testing.T) {
	f := setup(t)
	sink := &replySink{sent: make(chan *buffer.Buffer, 1)}
	s, err := drpc.ListenGate("127.0.0.1:0", drpc.QueueOptions{}, sink)
	check(t, err)
	defer s.Close()
	g := &registry.ServiceInstance{ID: "in", Name: "gate", Kind: "gate", State: "work", Endpoint: s.Endpoint()}
	check(t, f.Registry.Register(f.ctx, g))
	defer f.Registry.Deregister(f.ctx, g)
	n := New(f.Options)
	defer func() { check(t, n.Destroy()) }()
	type sourceKey struct{}
	received := make(chan string, 4)
	handler := func(c Context, input any) ([]byte, error) {
		var value string
		if err := c.Parse(&value); err != nil {
			t.Error(err)
		}
		if c.Actor().ID() != 87 || c.Context().Value(sourceKey{}) != c.Route() || input != nil {
			t.Error("上下文或执行身份错误")
		}
		if c.Route() == 1 {
			if c.GID() != "in" || c.NID() != "" || c.UID() != 42 || c.CID() != 9 {
				t.Error("Gate 身份错误")
			}
			out, err := bon.Marshal(value)
			if err != nil {
				t.Error(err)
			}
			if err = c.Response(out); err != nil {
				t.Error(err)
			}
		} else if c.NID() != "source" || c.GID() != "" || c.UID() != 87 {
			t.Error("内部身份错误")
		}
		received <- value
		return nil, nil
	}
	k := localKind(t, n, "room", 2, handler)
	check(t, k.AddMethod(2, handler))
	check(t, k.AddMethod(3, handler))
	if err = k.AddMethod(3, handler); err == nil {
		t.Fatal("覆盖静态方法")
	}
	delivered := make(chan error, 4)
	forward := func(c Context) {
		c.SetValue(sourceKey{}, c.Route())
		delivered <- c.Next()
	}
	check(t, k.Expose(1, ActorRoute{RouteOptions: RouteOptions{Stateful: true, Authorized: true}, Bound: true, Handler: forward}))
	check(t, k.Expose(2, ActorRoute{RouteOptions: RouteOptions{Internal: true}, Handler: forward}))
	if err = k.Expose(2, ActorRoute{Handler: forward}); err != ErrInvalidRoutes {
		t.Fatal(err)
	}
	if err = n.AddRouteHandler(1, forward, RouteOptions{}); err != ErrInvalidRoutes {
		t.Fatal(err)
	}
	check(t, n.AddEventHandler(drpc.Disconnected, func(c Context) {
		if err := c.Next(); err != nil {
			t.Error(err)
		}
	}))
	check(t, k.AddEventHandler(drpc.Disconnected, func(c Context) {
		if c.Actor().ID() != 87 || c.GID() != "in" || c.CID() != 9 || c.UID() != 42 {
			t.Error("事件副本身份错误")
		}
		received <- "断开"
	}))
	check(t, n.Start(f.ctx))
	if err = k.AddMethod(4, handler); err != ErrIllegalOperation {
		t.Fatal("运行期间改写方法表")
	}
	check(t, n.Nodes().BindNode(f.ctx, 42, f.Name, f.ID))
	gate, err := link.OpenNodes(f.ctx, f.Registry, f.Locator, link.ClientOptions(drpc.Gate, g.ID, false), nil)
	check(t, err)
	defer gate.Close()
	for !gate.HasNode(f.ID) {
		select {
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	clients := f.Options
	clients.ID, clients.Name = "source", "sender"
	source := New(clients)
	check(t, source.Start(f.ctx))
	defer func() { check(t, source.Destroy()) }()
	body, err := bon.Marshal("上行")
	check(t, err)
	up := func() error {
		b, err := (link.Message{Route: 1, Seq: 52, Data: body}).Pack(f.Codec)
		check(t, err)
		check(t, gate.Deliver(f.ctx, "", 9, 42, 1, b))
		return wait(t, delivered)
	}
	if err = up(); err != ErrNotBindActor {
		t.Fatal(err)
	}
	tell, err := bon.Marshal("内部")
	check(t, err)
	post := func() error {
		check(t, source.Deliver(f.ctx, f.ID, 87, link.Message{Route: 2, Data: tell}))
		return wait(t, delivered)
	}
	if err = post(); err != ErrNotFoundActor {
		t.Fatal("内部投递意外冷建", err)
	}
	a := activate(t, k, 87)
	check(t, a.Bind(42))
	check(t, gate.SetState(f.ctx, f.ID, drpc.Busy))
	check(t, up())
	check(t, post())
	if wait(t, received) != "上行" || wait(t, received) != "内部" {
		t.Fatal("单邮箱执行乱序")
	}
	reply := wait(t, sink.sent)
	defer reply.Release()
	route, seq, data, err := f.Codec.ExtractMessage(reply)
	if err != nil || route != 1 || seq != 52 || !bytes.Equal(data, body) {
		t.Fatal("原 CID 回包身份或载荷错误", route, seq, err)
	}
	check(t, gate.Trigger(f.ctx, drpc.Disconnected, 9, 42))
	if wait(t, received) != "断开" {
		t.Fatal("未转交订阅事件")
	}
	for _, tc := range []struct {
		id   int32
		want error
	}{{2, link.ErrIllegalRequest}, {3, link.ErrNotFoundRoute}} {
		b, err := (link.Message{Route: tc.id}).Pack(f.Codec)
		check(t, err)
		if err := gate.Deliver(f.ctx, "", 9, 42, tc.id, b); err != tc.want {
			t.Fatal("方法暴露范围错误", err)
		}
	}
}
