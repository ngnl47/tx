package cluster_test

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/gate"
	"github.com/ngnl47/tx/internal/cluster/gatecmd/gatecmdtest"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/protocol/bon"
	"github.com/redis/go-redis/v9"
)

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(4 * time.Second):
		t.Fatal("等待跨端事件超时")
	}
	panic("等待跨端事件超时")
}

// 同一条 WS 连接经 Unary 绑定，真实上下行使用 OneWay。先验证邮箱满时入口可以直接回复拒绝，
// 再让 Node 在相同的邮箱占用下进入 Hang，区分已开工回复和未开工丢弃。
func TestWSActorRoundTrip(t *testing.T) {
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const (
		uid    = 42
		route  = 70001
		listen = "127.0.0.1:0"
	)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ns := "tx-roundtrip-" + rand.Text()
	r, err := membership.Open([]string{etcd}, ns)
	check(err)
	defer func() { check(r.Close()) }()
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	defer db.Close()
	l := locator.New(ctx, db, ns)
	defer l.Close()
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		check(l.UnbindNode(cleanup, uid, "game", "game-1"))
	}()
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 4096})
	check(err)
	var posts [7]atomic.Int32
	commands := gatecmdtest.New(t)
	n := node.New(node.Options{
		ID: "game-1", Name: "game", Address: listen, Members: r, Locator: l, Codec: codec, Unmarshal: bon.Unmarshal,
		RPCClient: commands.Client,
		PostRoute: func(c actorruntime.Context) { posts[c.Seq()].Add(1) },
	})
	defer func() { check(n.Destroy()) }()
	connected := make(chan int64, 1)
	check(n.AddEventHandler(oneway.Connected, func(c actorruntime.Context) { connected <- c.CID() }))
	kind, err := n.RegisterActorKind("role", 1, nil)
	check(err)
	reply := func(c actorruntime.Context, text string) {
		data, err := bon.Marshal(text)
		if err == nil {
			err = c.Response(data)
		}
		if err != nil {
			t.Error(err)
		}
	}
	entered, resume := make(chan int32, 1), make(chan struct{}, 1)
	queued, discarded := make(chan struct{}), make(chan int32, 1)
	defer close(resume)
	check(kind.AddMethod(route, func(c actorruntime.Context, _ any) ([]byte, error) {
		if c.GID() != "gate" || c.NID() != "" || c.UID() != uid || c.Actor().ID() != uid {
			t.Error("上行来源或执行身份错误")
		}
		switch c.Seq() {
		case 1, 5:
			entered <- c.Seq()
			<-resume
		case 3, 6:
			t.Error("被拒或未开工请求进入业务执行", c.Seq())
		}
		var text string
		if err := c.Parse(&text); err != nil {
			t.Error(err)
			return nil, err
		}
		reply(c, text)
		return nil, nil
	}))
	check(kind.Expose(route, actorruntime.ActorRoute{
		RouteOptions: actorruntime.RouteOptions{Authorized: true, Stateful: true},
		Handler: func(c actorruntime.Context) {
			seq := c.Seq()
			if err := c.Next(); err == actorruntime.ErrActorMailboxFull {
				reply(c, "繁忙")
			} else if err != nil {
				t.Error(err)
			} else if seq == 6 {
				close(queued)
			}
		},
		Discard: func(c actorruntime.Context) { discarded <- c.Seq() },
	}))
	check(n.Start(ctx))
	owner, err := l.BindNodeIfAbsent(ctx, uid, "game", "game-1")
	check(err)
	if owner != "game-1" {
		t.Fatal("首次绑定失败", owner)
	}
	_, _, err = kind.Activate(ctx, uid)
	check(err)

	targets := make(chan int64, 6)
	ws := &network.Server{Protocol: network.WS, Address: listen, Options: network.Options{Codec: codec, WriteTimeout: time.Second, CloseTimeout: time.Second}}
	g := gate.New(gate.Options{ID: "gate", Address: listen, Server: ws, Members: r, Locator: l, Hooks: gate.Hooks{
		Push: func(_ context.Context, k oneway.Session, id int64, _ bool, _ []byte) (bool, error) {
			if k != oneway.Conn {
				t.Error("回复未定向原连接")
			}
			targets <- id
			return false, nil
		},
	}})
	check(g.Start(ctx))
	defer func() { check(g.Close()) }()
	commands.Serve(t, "gate", g.RegisterCommands)
	view := n
	for !view.HasGate("gate") {
		select {
		case <-ctx.Done():
			t.Fatal("未发现 Gate", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	dialer := client.New(ctx, client.Options{Protocol: network.WS, Codec: codec, DialTimeout: time.Second, WriteTimeout: time.Second, CloseTimeout: time.Second})
	defer dialer.Close()
	replies := make(chan client.Message, 6)
	conn, err := dialer.Dial(ctx, "ws://"+ws.Addr()+"/", client.Hooks{Receive: func(m client.Message) {
		m.Data = append([]byte(nil), m.Data...)
		replies <- m
	}})
	check(err)
	cid := wait(t, connected)
	check(view.BindGate(ctx, "gate", cid, uid))
	send := func(seq int32, text string) {
		t.Helper()
		body, err := bon.Marshal(text)
		check(err)
		check(conn.Send(client.Message{Route: route, Seq: seq, Data: body}))
	}
	expect := func(seq int32, text string) {
		t.Helper()
		if target := wait(t, targets); target != cid {
			t.Fatalf("回复目标 %d，期望原连接 %d", target, cid)
		}
		m := wait(t, replies)
		var got string
		check(bon.Unmarshal(m.Data, &got))
		if m.Route != route || m.Seq != seq || got != text {
			t.Fatalf("收到 %d/%d %q，期望 %d/%d %q", m.Route, m.Seq, got, route, seq, text)
		}
	}
	send(1, "执行中")
	if wait(t, entered) != 1 {
		t.Fatal("首条未开工")
	}
	send(2, "排队")
	send(3, "拒绝")
	expect(3, "繁忙")
	resume <- struct{}{}
	expect(1, "执行中")
	expect(2, "排队")
	send(4, "恢复")
	expect(4, "恢复")

	send(5, "排水")
	if wait(t, entered) != 5 {
		t.Fatal("排水前未开工")
	}
	send(6, "未开工")
	wait(t, queued)
	check(n.Quiesce())
	if n.State() != membership.Hang {
		t.Fatal("已开工的 Handler 未阻止 Node 退出")
	}
	resume <- struct{}{}
	expect(5, "排水")
	if seq := wait(t, discarded); seq != 6 {
		t.Fatal("丢弃了错误的请求", seq)
	}
	check(n.Close())
	for seq := 1; seq < len(posts); seq++ {
		if count := posts[seq].Load(); count != 1 {
			t.Fatalf("请求 %d 收尾 %d 次", seq, count)
		}
	}
	dialer.Close()
	check(g.Close())
	if g.ConnectionCount() != 0 || len(targets) != 0 || len(replies) != 0 {
		t.Fatal("物理连接残留或产生了额外回复")
	}
	// 未申请短断保留资格。断开应清理物理绑定，Node 退出仍保留实体归属。
	gid, err := l.LocateGate(ctx, uid)
	check(err)
	owner, err = l.LocateNode(ctx, uid, "game")
	check(err)
	if gid != "" || owner != "game-1" {
		t.Fatal("断开后的绑定不符合预期", gid, owner)
	}
}
