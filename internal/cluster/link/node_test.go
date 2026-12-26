package link

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func testSender(t *testing.T, id string, dir oneway.Direction, codec *packet.Codec, count int) *oneway.Sender {
	t.Helper()
	s, err := oneway.NewSender(id, dir, codec, count)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func linkCodec(t *testing.T) *packet.Codec {
	t.Helper()
	codec, err := packet.NewClientCodec(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	return codec
}

func TestDispatch(t *testing.T) {
	n := &Nodes{}
	n.sender = testSender(t, "gate", oneway.GateToNode, linkCodec(t), 0)
	members := []*membership.Member{}
	for i, s := range []string{"shut", "hang", "busy", "work"} {
		members = append(members, &membership.Member{ID: s, Alias: "game", State: s,
			Endpoint: fmt.Sprintf("oneway://127.0.0.1:%d", 9000+i), Routes: []membership.Route{{ID: 1}, {ID: 2, Internal: true}, {ID: 3, Authorized: true}, {ID: 4, Stateful: true}},
			Events: []int{1}})
	}
	n.updateMembers(members)
	for _, tc := range []struct {
		route int32
		uid   int64
		want  error
	}{
		{1, 0, nil}, {2, 42, ErrIllegalRequest}, {3, 0, ErrIllegalRequest}, {4, 0, ErrIllegalRequest}, {5, 42, ErrNotFoundRoute},
	} {
		if target, err := n.endpoint(t.Context(), tc.uid, tc.route); !errors.Is(err, tc.want) || err == nil && (target == nil || target != n.current.Load().byID["work"]) {
			t.Fatal(tc, target, err)
		}
	}
	n.updateMembers(members[:3])
	if target, err := n.endpoint(t.Context(), 0, 1); target == nil || target != n.current.Load().byID["busy"] || err != nil {
		t.Fatal(target, err)
	}
	n.updateMembers(members[:2])
	if _, err := n.endpoint(t.Context(), 0, 1); !errors.Is(err, ErrNotFoundEndpoint) {
		t.Fatal(err)
	}
	table := n.current.Load()
	if len(table.events[1]) != 1 || len(table.routes[4].byID) != 1 || table.routes[4].byID["hang"] == nil {
		t.Fatal("挂起和关闭节点范围错误")
	}
}

// 同一连接的读循环串行转交上行。旧实例已注销但 Redis 仍保留归属时，
// 首包可重查一次，不能让后续每一包都触发 HGET。
func TestRetiredOwnerUplink(t *testing.T) {
	f := setup(t)
	old := f.register(t, "node", "old", "oneway://127.0.0.1:7001")
	f.register(t, "node", "other", "oneway://127.0.0.1:7002")
	const players = 8
	for i := range players {
		uid := int64(42 + i)
		if err := f.l.BindNode(f.ctx, uid, "game", "old"); err != nil {
			t.Fatal(err)
		}
		defer f.l.UnbindNode(f.ctx, uid, "game", "old")
	}
	g, err := OpenNodes(f.ctx, f.r, f.l, f.options("gate", oneway.GateToNode))
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	var reads atomic.Int32
	f.db.AddHook(onLookup(func() { reads.Add(1) }))
	for i := range players {
		for range 2 {
			if target, err := g.endpoint(f.ctx, int64(42+i), 1); err != nil || target == nil || target != g.current.Load().byID["old"] {
				t.Fatal("预热旧归属", target, err)
			}
		}
	}
	if got := reads.Swap(0); got != players {
		t.Fatal("注销前热读重复查询", got)
	}
	if err := f.r.Deregister(f.ctx, old); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { return !g.HasNode("old") && g.HasNode("other") })
	for i := range players {
		for range 32 {
			if err := g.Deliver(f.ctx, int64(9+i), int64(42+i), 1, buffer.Wrap([]byte("up"))); !errors.Is(err, ErrNotFoundEndpoint) {
				t.Fatal("旧目标不可用时不得改派", err)
			}
		}
		if i == 0 {
			t.Logf("同一 CID 连续 32 包，HGET %d 次", reads.Load())
		}
	}
	if got := reads.Load(); got != players {
		t.Fatalf("旧实例注销后 %d 名玩家各 32 包，HGET %d 次，期望 %d 次", players, got, players)
	}
}

func TestNodeLinkDelivery(t *testing.T) {
	f := setup(t)
	received := make(chan string, 10)
	receive := func(source string, dir oneway.Direction, fr oneway.Frame) {
		if fr.Body != nil {
			defer fr.Body.Release()
		}
		if fr.Cmd == oneway.Trigger {
			received <- fmt.Sprintf("%s/%d/%d/%d", source, fr.CID, fr.UID, fr.Event)
			return
		}
		received <- fmt.Sprintf("%s/%d/%d/%d/%d/%d/%d/%s", source, dir, fr.CID, fr.UID, fr.Target, fr.Route, fr.Seq, fr.Body.Bytes())
	}
	s, err := oneway.Prepare("127.0.0.1:0", "a", oneway.NodeReceiver, f.codec, receive)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.Start()
	member := f.register(t, "node", "a", s.Endpoint())
	if _, err = f.l.BindNodeIfAbsent(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	g, err := OpenNodes(f.ctx, f.r, f.l, f.options("gate", oneway.GateToNode))
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if !g.HasNode("a") {
		t.Fatal("未同步加载首份名单")
	}
	check := func(want string) {
		t.Helper()
		select {
		case got := <-received:
			if got != want {
				t.Fatal(got, want)
			}
		case <-f.ctx.Done():
			t.Fatal("未收到", want)
		}
	}
	uplink := func(text string) error {
		b, err := (Message{Route: 1, Seq: 5, Data: []byte(text)}).Pack(f.codec)
		if err != nil {
			return err
		}
		return g.Deliver(f.ctx, 9, 42, 1, b)
	}
	if err = uplink("up"); err != nil {
		t.Fatal(err)
	}
	if err = g.Trigger(f.ctx, oneway.Disconnected, 9, 42); err != nil {
		t.Fatal(err)
	}
	check("gate/1/9/42/0/1/5/up")
	check("gate/9/42/3")
	for _, tc := range []struct {
		uid   int64
		route int32
		err   error
	}{
		{77, 1, ErrNotFoundUserLocation}, {42, 2, ErrIllegalRequest}, {42, 99, ErrNotFoundRoute},
	} {
		b := buffer.Wrap([]byte("body"))
		b.Share(2)
		err = g.Deliver(f.ctx, 9, tc.uid, tc.route, b)
		if !errors.Is(err, tc.err) || !b.Resize(4) {
			t.Fatal("拒绝或丢弃后未归还", tc, err)
		}
		b.Release()
	}
	sender, err := OpenNodes(f.ctx, f.r, f.l, f.options("sender", oneway.NodeToNode))
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	// 路由 2 已经登记，仍不能为未指定实例的 Tell 自动选址。
	body := buffer.Wrap([]byte("missing target"))
	body.Share(2)
	defer body.Release()
	if err = sender.Tell(f.ctx, "", 42, 2, 18, body); !errors.Is(err, ErrNotFoundEndpoint) || !body.Resize(1) {
		t.Fatal("空目标 Tell 未拒绝或未归还正文", err)
	}
	if err = sender.Tell(f.ctx, "a", 42, 2, 19, buffer.Wrap([]byte("tell"))); err != nil {
		t.Fatal(err)
	}
	check("sender/2/0/0/42/2/19/tell")
	if err = f.r.Deregister(f.ctx, member); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { return !g.HasNode("a") && !sender.HasNode("a") })
	if err = sender.Tell(f.ctx, "a", 42, 2, 19, buffer.Wrap([]byte("retired"))); !errors.Is(err, ErrNotFoundEndpoint) {
		t.Fatal(err)
	}
	if id, err := f.l.LocateNode(f.ctx, 42, "game"); err != nil || id != "a" {
		t.Fatal("摘除不应解绑", id, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := oneway.Prepare(s.Addr(), "b", oneway.NodeReceiver, f.codec, receive)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	next.Start()
	f.register(t, "node", "b", next.Endpoint())
	f.wait(t, func() bool { return g.HasNode("b") })
	if err = uplink("skip"); !errors.Is(err, ErrNotFoundEndpoint) {
		t.Fatal(err)
	}
	if err = f.l.BindNode(f.ctx, 42, "game", "b"); err != nil {
		t.Fatal(err)
	}
	if err = uplink("moved"); err != nil {
		t.Fatal(err)
	}
	check("gate/1/9/42/0/1/5/moved")
}

// 同一 UID 可有不同服务的归属。旧宿主的解绑和迟到查询都不能覆盖新宿主。
func TestNodeOwnerChange(t *testing.T) {
	f := setup(t)
	n, err := OpenNodes(f.ctx, f.r, f.l, f.options("a", oneway.NodeToNode))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	for _, service := range []string{"game", "other"} {
		if err := f.l.BindNode(f.ctx, 42, service, "a"); err != nil {
			t.Fatal(err)
		}
	}
	if id, err := n.LocateNode(f.ctx, 42, "game"); err != nil || id != "a" {
		t.Fatal("预热本地缓存", id, err)
	}
	other := locator.New(f.ctx, f.db, f.prefix)
	defer other.Close()
	if err := other.BindNode(f.ctx, 42, "game", "b"); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool {
		id, err := n.LocateNode(f.ctx, 42, "game")
		return err == nil && id == "b"
	})
	if err := f.l.UnbindNode(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	f.l.ObserveNode(&locator.Event{UID: 42, InsName: "game", InsID: "a", Type: locator.UnbindNode})
	if id, err := n.LocateNode(f.ctx, 42, "game"); err != nil || id != "b" {
		t.Fatal("迟到解绑覆盖新位置", id, err)
	}
	if id, err := f.l.LocateNode(f.ctx, 42, "other"); err != nil || id != "a" {
		t.Fatal("误改其他服务的归属", id, err)
	}
}

// 未订阅没有本地提交。按订阅者独立计拒绝；Tell 定位失败只计一次，且交还正文。
func TestNodeLocalRejectionAccounting(t *testing.T) {
	n := &Nodes{}
	n.sender = testSender(t, "gate", oneway.GateToNode, linkCodec(t), 0)
	var rejected atomic.Int32
	onFailure := func(stage string) {
		if stage != "send_rejected" {
			t.Errorf("意外失败分类 %s", stage)
		}
		rejected.Add(1)
	}
	n.sender.OnFailure = onFailure
	n.updateMembers([]*membership.Member{
		{ID: "a", State: "work", Endpoint: "oneway://127.0.0.1:1", Events: []int{int(oneway.Connected)}},
		{ID: "b", State: "work", Endpoint: "oneway://127.0.0.1:2", Events: []int{int(oneway.Connected)}},
	})
	if err := n.Trigger(t.Context(), oneway.Disconnected, 7, 0); err != ErrNotFoundEvent || rejected.Load() != 0 {
		t.Fatal(err, rejected.Load())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := n.Trigger(ctx, oneway.Connected, 7, 0); !errors.Is(err, context.Canceled) || rejected.Load() != 2 {
		t.Fatal(err, rejected.Load())
	}

	caller := &Nodes{}
	caller.sender = testSender(t, "game", oneway.NodeToNode, linkCodec(t), 0)
	caller.sender.OnFailure = onFailure
	caller.updateMembers(nil)
	body := buffer.Alloc(0, 8)
	body.Share(2)
	defer body.Release()
	if err := caller.Tell(t.Context(), "missing", 3, 7, 8, body); err != ErrNotFoundEndpoint || rejected.Load() != 3 || !body.Resize(8) {
		t.Fatal("实例缺失后的拒绝计数或所有权错误", err, rejected.Load())
	}
}
