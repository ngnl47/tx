package link

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
)

type nodeSink struct {
	drpc.NodeProvider
	got chan string
}

func (n *nodeSink) Deliver(_ context.Context, gid, nid string, cid, uid int64, b *buffer.Buffer) error {
	defer b.Release()
	n.got <- fmt.Sprintf("%s/%s/%d/%d/%s", gid, nid, cid, uid, b.Bytes())
	return nil
}

func (n *nodeSink) Trigger(_ context.Context, gid string, cid, uid int64, e drpc.Event) error {
	n.got <- fmt.Sprintf("%s/%d/%d/%d", gid, cid, uid, e)
	return nil
}

func TestDispatch(t *testing.T) {
	n := &Nodes{kind: drpc.Gate}
	members := []*registry.ServiceInstance{}
	for i, s := range []string{"shut", "hang", "busy", "work"} {
		members = append(members, &registry.ServiceInstance{ID: s, Alias: "game", State: s,
			Endpoint: fmt.Sprintf("drpc://127.0.0.1:%d", 9000+i), Routes: []registry.Route{{ID: 1}, {ID: 2, Internal: true}, {ID: 3, Authorized: true}, {ID: 4, Stateful: true}},
			Events: []int{1}})
	}
	n.current.Store(snapshot(members))
	for _, tc := range []struct {
		route int32
		uid   int64
		want  error
	}{
		{1, 0, nil}, {2, 42, ErrIllegalRequest}, {3, 0, ErrIllegalRequest}, {4, 0, ErrIllegalRequest}, {5, 42, ErrNotFoundRoute},
	} {
		if addr, err := n.endpoint(t.Context(), tc.uid, tc.route); !errors.Is(err, tc.want) || err == nil && addr != "127.0.0.1:9003" {
			t.Fatal(tc, addr, err)
		}
	}
	n.current.Store(snapshot(members[:3]))
	if addr, err := n.endpoint(t.Context(), 0, 1); addr != "127.0.0.1:9002" || err != nil {
		t.Fatal(addr, err)
	}
	n.current.Store(snapshot(members[:2]))
	if _, err := n.endpoint(t.Context(), 0, 1); !errors.Is(err, ErrNotFoundEndpoint) {
		t.Fatal(err)
	}
	table := n.current.Load()
	if len(table.events[1]) != 1 || len(table.routes[4].byID) != 1 || table.routes[4].byID["hang"] == "" {
		t.Fatal("挂起和关闭节点范围错误")
	}
}

func TestNodeLinkDelivery(t *testing.T) {
	f := setup(t)
	sink := &nodeSink{got: make(chan string, 10)}
	s, err := drpc.ListenNode("127.0.0.1:0", drpc.QueueOptions{}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	member := f.register(t, "node", "a", s.Endpoint())
	if _, err = f.l.BindNodeIfAbsent(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	g, err := OpenNodes(f.ctx, f.r, f.l, ClientOptions(drpc.Gate, "gate", false), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if !g.HasNode("a") {
		t.Fatal("未同步加载首份名单")
	}
	g.changed(&locator.Event{UID: 42, InsName: "game", InsID: "old", Type: locator.BindNode})
	check := func(want string) {
		t.Helper()
		select {
		case got := <-sink.got:
			if got != want {
				t.Fatal(got, want)
			}
		case <-f.ctx.Done():
			t.Fatal("未收到", want)
		}
	}
	if err = g.Deliver(f.ctx, "", 9, 42, 1, buffer.Wrap([]byte("up"))); err != nil {
		t.Fatal(err)
	}
	if err = g.Trigger(f.ctx, drpc.Disconnected, 9, 42); err != nil {
		t.Fatal(err)
	}
	check("gate//9/42/up")
	check("gate/9/42/3")
	for _, tc := range []struct {
		id    string
		uid   int64
		route int32
		err   error
	}{
		{"", 77, 1, nil}, {"", 42, 2, ErrIllegalRequest}, {"a", 42, 2, ErrIllegalRequest}, {"", 42, 99, ErrNotFoundRoute},
	} {
		b := buffer.Wrap([]byte("body"))
		b.Share(2)
		err = g.Deliver(f.ctx, tc.id, 9, tc.uid, tc.route, b)
		if !errors.Is(err, tc.err) || !b.Resize(4) {
			t.Fatal("拒绝或丢弃后未归还", tc, err)
		}
		b.Release()
	}
	sender, err := OpenNodes(f.ctx, f.r, f.l, ClientOptions(drpc.Node, "sender", false), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if err = sender.Deliver(f.ctx, "a", 0, 42, 2, buffer.Wrap([]byte("tell"))); err != nil {
		t.Fatal(err)
	}
	check("/sender/0/42/tell")
	if err = f.r.Deregister(f.ctx, member); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { return !g.HasNode("a") && !sender.HasNode("a") })
	if err = sender.Deliver(f.ctx, "a", 0, 42, 2, buffer.Wrap([]byte("retired"))); !errors.Is(err, ErrNotFoundEndpoint) {
		t.Fatal(err)
	}
	if id, err := f.l.LocateNode(f.ctx, 42, "game"); err != nil || id != "a" {
		t.Fatal("摘除不应解绑", id, err)
	}
	f.register(t, "node", "b", s.Endpoint())
	f.wait(t, func() bool { return g.HasNode("b") })
	if err = g.Deliver(f.ctx, "", 9, 42, 1, buffer.Wrap([]byte("skip"))); !errors.Is(err, ErrNotFoundEndpoint) {
		t.Fatal(err)
	}
	if err = f.l.BindNode(f.ctx, 42, "game", "b"); err != nil {
		t.Fatal(err)
	}
	if err = g.Deliver(f.ctx, "", 9, 42, 1, buffer.Wrap([]byte("moved"))); err != nil {
		t.Fatal(err)
	}
	check("gate//9/42/moved")
}

func TestReleaseBindings(t *testing.T) {
	f := setup(t)
	var count, adds atomic.Int64
	n, err := OpenNodes(f.ctx, f.r, f.l, ClientOptions(drpc.Node, "a", false), func(delta int) {
		if delta > 0 {
			adds.Add(1)
		}
		if count.Add(int64(delta)) < 0 {
			t.Error("重复释放")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err = n.BindNode(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	if err = n.BindNode(f.ctx, 42, "other", "a"); err != nil {
		t.Fatal(err)
	}
	if count.Load() != 2 {
		t.Fatal(count.Load())
	}
	if err = f.l.BindNode(f.ctx, 42, "game", "b"); err != nil {
		t.Fatal(err)
	}
	f.wait(t, func() bool { return count.Load() == 1 })
	if err = n.UnbindNode(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	n.changed(&locator.Event{UID: 42, InsName: "game", InsID: "a", Type: locator.UnbindNode})
	if id := n.update(key{42, "game"}, "a", true); id != "b" {
		t.Fatal("迟到读取覆盖新位置", id)
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			k := key{int64(i + 100), "game"}
			n.update(k, "a", false)
			n.ReleaseNodeBindings()
			n.remove(k, "a")
		})
	}
	wg.Wait()
	total := adds.Load()
	if err = n.BindNode(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	if err = n.UnbindNode(f.ctx, 42, "game", "a"); err != nil {
		t.Fatal(err)
	}
	n.ReleaseNodeBindings()
	if count.Load() != 0 || total != adds.Load() {
		t.Fatal("释放后仍增减计数", count.Load())
	}
	if id, err := f.l.LocateNode(f.ctx, 42, "other"); err != nil || id != "a" {
		t.Fatal("提前删除远端绑定", id, err)
	}
}
