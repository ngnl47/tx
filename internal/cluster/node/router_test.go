package node

import (
	"bytes"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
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

// 上行固定头已由单向读者校验并拆出，Router 只接管正文。
func uplink(route, seq int32, uid int64) oneway.Frame {
	return oneway.Frame{Cmd: oneway.Uplink, Route: route, Seq: seq, CID: 9, UID: uid, Body: buffer.Wrap(nil)}
}

func TestNodeMessageFailures(t *testing.T) {
	f := setup(t)
	failures := make(chan string, 8)
	f.Failure = func(reason string) { failures <- reason }
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.AddRouteHandler(1, func(actorruntime.Context) { t.Error("拒绝帧进入了 Router") }, actorruntime.RouteOptions{Stateful: true}))
	check(t, n.Start(f.ctx))
	check(t, f.Locator.BindNode(f.ctx, 43, f.Name, "other"))
	for _, tc := range []struct {
		reason string
		uid    int64
		want   error
	}{
		{"route", 42, nil},
		{"uid", 0, transport.ErrInvalidArgument},
		{"locate", 42, link.ErrNotFoundUserLocation},
		{"session", 43, transport.ErrNotFoundSession},
		{"shutdown", 42, ErrNodeShutdown},
	} {
		route := int32(1)
		if tc.reason == "route" {
			route = 2
		}
		if tc.reason == "shutdown" {
			check(t, n.Close())
		}
		frame := uplink(route, 0, tc.uid)
		frame.Body.Share(2)
		err := n.deliver("gate", oneway.GateToNode, frame)
		if got := wait(t, failures); err != tc.want || got != tc.reason || len(failures) != 0 {
			t.Fatal(tc.reason, got, err)
		}
		checkReleased(t, frame.Body)
	}
}

// 关闭前已通过路由检查的帧，若在等队列空位时被唤醒，只记一次入队失败。
func TestNodeEnqueueShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLocal(t)
		var failures []string
		n.opts.Failure = func(reason string) { failures = append(failures, reason) }
		resume := make(chan struct{})
		check(t, n.AddRouteHandler(1, func(actorruntime.Context) { <-resume }, actorruntime.RouteOptions{}))
		startLocal(t, n)
		n.Router.Start()
		defer n.Router.Stop()
		defer close(resume)

		// 阻塞消费者后持续投递至真正满载，不读取 Router 私有队列或复制容量常量。
		var pending *buffer.Buffer
		result := make(chan error, 1)
		go func() {
			for {
				frame := uplink(1, 0, 42)
				frame.Body.Share(2)
				if err := n.deliver("gate", oneway.GateToNode, frame); err != nil {
					pending = frame.Body
					result <- err
					return
				}
				frame.Body.Release()
			}
		}()
		synctest.Wait()
		check(t, n.Close())
		if err := <-result; err != ErrNodeShutdown || len(failures) != 1 || failures[0] != "enqueue" {
			t.Fatalf("等待入队时关闭，错误 %v，观测 %v", err, failures)
		}
		checkReleased(t, pending)
	})
}

// 两种静态入口均由本代实例决定准入。权威归属已建立但本地尚未公布或已经撤销时，不能交付。
func TestStatefulActorAdmission(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	forwarded := make(chan error, 1)
	handled := make(chan int64, 1)
	handle := func(c actorruntime.Context, _ any) ([]byte, error) {
		if c.Route() != 2 || c.UID() != 43 {
			t.Error("未获准的请求进入业务")
		}
		handled <- c.Actor().ID()
		return nil, nil
	}
	k := localKind(t, n, "room", 1, handle)
	forward := func(c actorruntime.Context) { forwarded <- c.Next() }
	opts := actorruntime.RouteOptions{Stateful: true, Authorized: true}
	check(t, k.Expose(1, actorruntime.ActorRoute{RouteOptions: opts, Handler: forward}))
	check(t, k.AddMethod(2, handle))
	check(t, k.Expose(2, actorruntime.ActorRoute{RouteOptions: opts, Bound: true, Handler: forward}))
	check(t, n.Start(f.ctx))
	deliver := func(route int32, uid int64) error {
		t.Helper()
		return n.deliver("gate", oneway.GateToNode, uplink(route, 0, uid))
	}
	if err := deliver(1, 0); err != transport.ErrInvalidArgument {
		t.Fatal("稳定实体仍须核对 UID", err)
	}
	check(t, deliver(1, 42))
	if err := wait(t, forwarded); err != actorruntime.ErrNotFoundActor {
		t.Fatal("未激活实体应由本地查找拒绝", err)
	}
	if err := deliver(2, 0); err != transport.ErrInvalidArgument {
		t.Fatal("关联路由仍须核对 UID", err)
	}
	check(t, deliver(2, 43))
	if err := wait(t, forwarded); err != actorruntime.ErrNotBindActor {
		t.Fatal("尚未关联的玩家应由本地查找拒绝", err)
	}
	room := activate(t, k, 42)
	check(t, f.Locator.BindNode(f.ctx, 43, f.Name, f.ID))
	check(t, deliver(2, 43))
	if err := wait(t, forwarded); err != actorruntime.ErrNotBindActor {
		t.Fatal("仅有权威归属不能授权执行", err)
	}
	check(t, room.Bind(43))
	check(t, room.Bind(43)) // 同一实例重复关联不产生第二份解绑权。
	check(t, deliver(2, 43))
	check(t, wait(t, forwarded))
	if id := wait(t, handled); id != 42 {
		t.Fatal("关联消息投递到错误实例", id)
	}
	if !room.Unbind(43) {
		t.Fatal("撤销关联失败")
	}
	check(t, deliver(2, 43))
	if err := wait(t, forwarded); err != actorruntime.ErrNotBindActor {
		t.Fatal("本地撤销后仍能继续交付", err)
	}
	// 固定 Lookup 成功后、入箱前开始排水的交错，旧句柄不能绕过停止信号。
	target, err := k.Lookup(42)
	check(t, err)
	check(t, n.Quiesce())
	if err := target.Deliver(42, link.Message{Route: 1}); err != actorruntime.ErrActorNotStarted {
		t.Fatal("排水后旧句柄仍可投递", err)
	}
}

// 固定 Next 中 LookupBound 成功后、入箱前的交错。解绑只撤销后续查找，
// 已取得的句柄仍指向旧实例，是否仍有业务资格由执行时校验。
func TestBoundLookupBeforeHandoff(t *testing.T) {
	n := newLocal(t)
	handled := make(chan int64, 1)
	k := localKind(t, n, "room", 1, func(c actorruntime.Context, _ any) ([]byte, error) {
		handled <- c.Actor().ID()
		return nil, nil
	})
	startLocal(t, n)
	old, next := activate(t, k, 1), activate(t, k, 2)
	check(t, old.Bind(42))
	selected, err := k.LookupBound(42)
	check(t, err)
	if !old.Unbind(42) {
		t.Fatal("无法撤销旧关联")
	}
	check(t, next.Bind(42))
	if current, err := k.LookupBound(42); current != next || err != nil {
		t.Fatal("新查找未选中新绑定", err)
	}
	check(t, selected.Deliver(42, link.Message{Route: 1}))
	if id := wait(t, handled); id != old.ID() {
		t.Fatal("已取得的句柄跟随玩家换绑", id)
	}
	old.RequestStop()
	if err := selected.Deliver(42, link.Message{Route: 1}); err != actorruntime.ErrActorNotStarted {
		t.Fatal("已停止的句柄仍能入箱", err)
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
	check(t, n.AddRouteHandler(7, func(c actorruntime.Context) {
		close(entered)
		<-resume
		result <- c.Response(nil)
	}, actorruntime.RouteOptions{}))
	check(t, n.Start(f.ctx))
	check(t, n.deliver("missing", oneway.GateToNode, uplink(7, 0, 42)))
	wait(t, entered)
	check(t, n.Close())
	if n.State() != membership.Shut {
		t.Fatal(n.State())
	}
	release()
	if err := wait(t, result); err != ErrNodeShutdown {
		t.Fatal("Shut 后仍在寻址", err)
	}
}

// 真实 Link 和单向连接验证公开路由只查已有实例，Gate 按玩家绑定、内部 Tell 按实体 ID 寻址。
func TestNodeStaticDispatch(t *testing.T) {
	f := setup(t)
	replies := make(chan *buffer.Buffer, 1)
	receive := func(source string, dir oneway.Direction, frame oneway.Frame) {
		if source != f.ID || dir != oneway.NodeToGate || frame.Cmd != oneway.Push || frame.Kind != oneway.Conn || frame.Target != 9 || frame.Disconnect {
			t.Errorf("回包来源或目标有误 %s %s %+v", source, dir, frame)
		}
		replies <- frame.Body
	}
	s, err := oneway.Prepare("127.0.0.1:0", "in", oneway.GateReceiver, f.Codec, receive)
	check(t, err)
	s.Start()
	defer s.Close()
	g := &membership.Member{ID: "in", Name: "gate", Kind: "gate", State: "work", Endpoint: s.Endpoint()}
	check(t, f.Members.Register(f.ctx, g))
	defer f.Members.Deregister(f.ctx, g)
	n := New(f.Options)
	defer func() { check(t, n.Destroy()) }()
	type sourceKey struct{}
	received := make(chan string, 4)
	handler := func(c actorruntime.Context, input any) ([]byte, error) {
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
		} else if c.NID() != "source" || c.GID() != "" || c.UID() != 87 || c.CID() != 0 || c.Seq() != 53 {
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
	forward := func(c actorruntime.Context) {
		c.SetValue(sourceKey{}, c.Route())
		delivered <- c.Next()
	}
	check(t, k.Expose(1, actorruntime.ActorRoute{RouteOptions: actorruntime.RouteOptions{Stateful: true, Authorized: true}, Bound: true, Handler: forward}))
	check(t, k.Expose(2, actorruntime.ActorRoute{RouteOptions: actorruntime.RouteOptions{Internal: true}, Handler: forward}))
	if err = k.Expose(2, actorruntime.ActorRoute{Handler: forward}); err != actorruntime.ErrInvalidRoutes {
		t.Fatal(err)
	}
	if err = n.AddRouteHandler(1, forward, actorruntime.RouteOptions{}); err != actorruntime.ErrInvalidRoutes {
		t.Fatal(err)
	}
	check(t, n.AddEventHandler(oneway.Disconnected, func(c actorruntime.Context) {
		if err := c.Next(); err != nil {
			t.Error(err)
		}
	}))
	check(t, k.AddEventHandler(oneway.Disconnected, func(c actorruntime.Context) {
		if c.Actor().ID() != 87 || c.GID() != "in" || c.CID() != 9 || c.UID() != 42 {
			t.Error("事件副本身份错误")
		}
		received <- "断开"
	}))
	check(t, n.Start(f.ctx))
	if err = k.AddMethod(4, handler); err != ErrIllegalOperation {
		t.Fatal("运行期间改写方法表")
	}
	check(t, f.Locator.BindNode(f.ctx, 42, f.Name, f.ID))
	gate, err := link.OpenNodes(f.ctx, f.Members, f.Locator, link.Options{ID: g.ID, Direction: oneway.GateToNode, Codec: f.Codec})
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
		check(t, gate.Deliver(f.ctx, 9, 42, 1, b))
		return wait(t, delivered)
	}
	if err = up(); err != actorruntime.ErrNotBindActor {
		t.Fatal(err)
	}
	tell, err := bon.Marshal("内部")
	check(t, err)
	post := func() error {
		check(t, source.Deliver(f.ctx, f.ID, 87, link.Message{Route: 2, Seq: 53, Data: tell}))
		return wait(t, delivered)
	}
	if err = post(); err != actorruntime.ErrNotFoundActor {
		t.Fatal("内部投递意外冷建", err)
	}
	a := activate(t, k, 87)
	check(t, a.Bind(42))
	check(t, n.SetState(membership.Busy))
	check(t, up())
	check(t, post())
	if wait(t, received) != "上行" || wait(t, received) != "内部" {
		t.Fatal("单邮箱执行乱序")
	}
	reply := wait(t, replies)
	defer reply.Release()
	route, seq, data, err := f.Codec.ExtractMessage(reply)
	if err != nil || route != 1 || seq != 52 || !bytes.Equal(data, body) {
		t.Fatal("原 CID 回包身份或载荷错误", route, seq, err)
	}
	check(t, gate.Trigger(f.ctx, oneway.Disconnected, 9, 42))
	if wait(t, received) != "断开" {
		t.Fatal("未转交订阅事件")
	}
	for _, tc := range []struct {
		id   int32
		want error
	}{{2, link.ErrIllegalRequest}, {3, link.ErrNotFoundRoute}} {
		b, err := (link.Message{Route: tc.id}).Pack(f.Codec)
		check(t, err)
		if err := gate.Deliver(f.ctx, 9, 42, tc.id, b); err != tc.want {
			t.Fatal("方法暴露范围错误", err)
		}
	}
}
