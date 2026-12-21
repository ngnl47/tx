package gate

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/redis/go-redis/v9"
)

type fixture struct {
	ctx context.Context
	db  *redis.Client
	Options
	g         *Gate
	down      *link.Gates
	dialer    *client.Client
	connected chan *network.Conn
	failures  chan string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wait[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(4 * time.Second):
		t.Fatal("等待事件超时")
	}
	panic("等待事件超时")
}

func setup(t *testing.T) *fixture {
	t.Helper()
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ns := "tx-gate-" + rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	r, err := registry.Open([]string{etcd}, ns)
	check(t, err)
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	t.Cleanup(func() {
		defer db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := db.Del(ctx, ns+":locate:user:42:gate", ns+":locate:user:298:gate", ns+":locate:user:42:node").Err(); err != nil {
			t.Error(err)
		}
	})
	l := locator.New(ctx, db, ns)
	t.Cleanup(func() { l.Close() })
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 4096})
	check(t, err)
	s := &network.Server{Protocol: network.WS, Address: "127.0.0.1:0", Options: network.Options{Codec: codec, WriteTimeout: time.Second, CloseTimeout: time.Second}}
	f := &fixture{ctx: ctx, db: db, Options: Options{ID: "gate", Address: "127.0.0.1:0", Server: s, Registry: r, Locator: l},
		connected: make(chan *network.Conn, 8), failures: make(chan string, 16)}
	f.Hooks.Connect = func(c *network.Conn) { f.connected <- c }
	f.Hooks.Failure = func(reason string) { f.failures <- reason }
	return f
}

func (f *fixture) start(t *testing.T) {
	t.Helper()
	f.g = New(f.Options)
	check(t, f.g.Start(f.ctx))
	t.Cleanup(func() {
		if err := f.g.Close(); err != nil {
			t.Error(err)
		}
	})
	var err error
	f.down, err = link.OpenGates(f.ctx, f.Registry, f.Locator, link.ClientOptions(drpc.Node, "game", false), f.Server.Codec)
	check(t, err)
	t.Cleanup(func() { f.down.Close() })
	f.dialer = client.New(f.ctx, client.Options{Protocol: f.Server.Protocol, Codec: f.Server.Codec, DialTimeout: time.Second, WriteTimeout: time.Second, CloseTimeout: time.Second})
	t.Cleanup(f.dialer.Close)
}

func (f *fixture) dial(t *testing.T, receive func(client.Message)) (*client.Conn, *network.Conn) {
	t.Helper()
	addr := f.Server.Addr()
	if f.Server.Protocol == network.WS {
		addr = "ws://" + addr + "/"
	}
	c, err := f.dialer.Dial(f.ctx, addr, client.Hooks{Receive: receive})
	check(t, err)
	return c, wait(t, f.connected)
}

func (f *fixture) owner(t *testing.T, uid int64, want string) {
	t.Helper()
	id, err := f.Locator.LocateGate(f.ctx, uid)
	if err != nil || id != want {
		t.Fatalf("UID %d 归属为 %q，期望 %q，错误 %v", uid, id, want, err)
	}
}

type trace struct {
	cid, uid int64
	event    drpc.Event
	seq      int32
	body     string
}

type observer struct {
	drpc.NodeProvider
	records chan trace
	resume  chan struct{}
	codec   *packet.Codec
}

func (o *observer) Trigger(_ context.Context, gid string, cid, uid int64, e drpc.Event) error {
	o.records <- trace{cid, uid, e, 0, gid}
	if e == drpc.Disconnected {
		<-o.resume
	}
	return nil
}
func (o *observer) Deliver(_ context.Context, gid, nid string, cid, uid int64, b *buffer.Buffer) error {
	defer b.Release()
	route, seq, body, err := o.codec.ExtractMessage(b)
	if err != nil || route != 70001 || gid != "gate" || nid != "" {
		return transport.ErrInvalidMessage
	}
	o.records <- trace{cid, uid, 0, seq, string(body)}
	return nil
}

func (f *fixture) node(t *testing.T, m *registry.ServiceInstance) {
	t.Helper()
	m.ID, m.Name, m.Kind, m.Alias = "n", "node", "node", "game"
	check(t, f.Registry.Register(f.ctx, m))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := f.Registry.Deregister(ctx, m); err != nil {
			t.Error(err)
		}
	})
}

// 同一 CID 的连接和上行共用选路。远端断开处理阻塞不应拖住本地关闭。
func TestGateEventsAndDelivery(t *testing.T) {
	f := setup(t)
	o := &observer{records: make(chan trace, 16), resume: make(chan struct{}), codec: f.Server.Codec}
	s, err := drpc.ListenNode("127.0.0.1:0", drpc.QueueOptions{}, o)
	check(t, err)
	t.Cleanup(func() { close(o.resume); s.Close() })
	f.node(t, &registry.ServiceInstance{Endpoint: s.Endpoint(), State: "work", Routes: []registry.Route{{ID: 70001, Stateful: true}, {ID: 2, Internal: true}}, Events: []int{1, 2, 3}})
	check(t, f.Locator.BindNode(f.ctx, 42, "game", "n"))
	f.start(t)
	check(t, f.down.SetState(f.ctx, f.ID, drpc.Busy))
	if state, err := f.down.GetState(f.ctx, f.ID); err != nil || state != drpc.Busy {
		t.Fatal(state, err)
	}
	c, raw := f.dial(t, nil)
	id := raw.ID()
	want := func(rec trace) {
		t.Helper()
		if got := wait(t, o.records); got != rec {
			t.Fatalf("收到 %+v，期望 %+v", got, rec)
		}
	}
	check(t, f.down.BindGate(f.ctx, f.ID, id, 42))
	want(trace{id, 0, drpc.Connected, 0, f.ID})
	want(trace{id, 42, drpc.Reconnected, 0, f.ID})
	target := link.Target{Kind: drpc.User, ID: 42}
	if ip, err := f.down.GetIP(f.ctx, target); err != nil || ip != "127.0.0.1" {
		t.Fatal(ip, err)
	}
	if n, err := f.down.Stat(f.ctx, drpc.User); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	for i := range 4 {
		check(t, c.Send(client.Message{Route: 70001, Seq: int32(i + 1), Data: []byte("业务正文")}))
	}
	for i := range 4 {
		want(trace{id, 42, 0, int32(i + 1), "业务正文"})
	}
	check(t, c.Send(client.Message{Route: 999}))
	check(t, c.Send(client.Message{Route: 2}))
	if wait(t, f.failures) != "route" || wait(t, f.failures) != "delivery" {
		t.Fatal("失败分类不符")
	}
	check(t, f.down.Disconnect(f.ctx, target, false))
	want(trace{id, 42, drpc.Disconnected, 0, f.ID})
	wait(t, c.Done())
	if f.g.ConnectionCount() != 0 {
		t.Fatal("物理计数未释放")
	}
	f.owner(t, 42, "")
	done := make(chan error, 1)
	go func() { done <- f.g.Close() }()
	check(t, wait(t, done))
	if _, err := f.g.nodes.GetState(f.ctx, "n"); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

// 不登记 Node。非法来源不能进入连接表，本地拒绝帧先于主动断开。
func TestGateAccessRejection(t *testing.T) {
	f := setup(t)
	closed := make(chan int64, 2)
	f.Server.CheckOrigin = func(r *http.Request) bool { return r.Header.Get("Origin") == "" }
	f.Hooks.Disconnect = func(c *network.Conn) { closed <- c.ID() }
	f.Hooks.Filter = func(c *network.Conn, route, seq int32, data []byte, err error) bool {
		if err == nil && (route != 7 || string(data) != "bad") {
			t.Errorf("非法控制帧 %d/%q", route, data)
		}
		b, e := f.Server.Codec.PackMessage(8, seq, buffer.Wrap([]byte("rejected")))
		if e == nil {
			if e = c.Push(b); e != nil {
				b.Release()
			}
		}
		if e != nil {
			t.Error(e)
		}
		c.Shutdown(false)
		return false
	}
	f.start(t)
	addr := "ws://" + f.Server.Addr() + "/"
	_, res, err := websocket.DefaultDialer.DialContext(f.ctx, addr, http.Header{"Origin": {"https://denied.invalid"}})
	if err == nil || res == nil || res.StatusCode != http.StatusForbidden {
		t.Fatal(res, err)
	}
	res.Body.Close()
	if f.g.ConnectionCount() != 0 || len(f.connected) != 0 {
		t.Fatal("拒绝来源误接入")
	}
	for _, badFrame := range []bool{false, true} {
		c, _, err := websocket.DefaultDialer.DialContext(f.ctx, addr, nil)
		check(t, err)
		defer c.Close()
		check(t, c.SetReadDeadline(time.Now().Add(3*time.Second)))
		raw := wait(t, f.connected)
		data := []byte{0, 0, 0, 1, 0}
		if !badFrame {
			b, err := f.Server.Codec.PackMessage(7, 0, buffer.Wrap([]byte("bad")))
			check(t, err)
			data = b.Bytes()
			defer b.Release()
		}
		check(t, c.WriteMessage(websocket.BinaryMessage, data))
		_, data, err = c.ReadMessage()
		check(t, err)
		b := buffer.Wrap(data)
		route, _, body, err := f.Server.Codec.ExtractMessage(b)
		if err != nil || route != 8 || string(body) != "rejected" {
			t.Fatal("未收到拒绝帧", err)
		}
		b.Release()
		if _, _, err = c.ReadMessage(); err == nil {
			t.Fatal("拒绝后仍能收包")
		}
		if wait(t, closed) != raw.ID() {
			t.Fatal("断开身份不符")
		}
		wait(t, raw.Done())
	}
	if len(f.failures) != 1 || wait(t, f.failures) != "unpack" || f.g.ConnectionCount() != 0 {
		t.Fatal("失败观测或物理接入计数异常")
	}
}

// 断开回调尚未完成时保留 Hang 和下行资源。退出后不能以状态刷新复活登记。
func TestGateConcurrentClose(t *testing.T) {
	f := setup(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	f.Hooks.Disconnect = func(*network.Conn) { close(entered); <-resume }
	f.start(t)
	defer release()
	_, raw := f.dial(t, nil)
	check(t, f.down.BindGate(f.ctx, f.ID, raw.ID(), 42))
	addr := f.Server.Addr()
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- f.g.Close() }()
	}
	wait(t, entered)
	if state, err := f.down.GetState(f.ctx, f.ID); err != nil || state != drpc.Hang {
		t.Fatal(state, err)
	}
	if err := f.down.SetState(f.ctx, f.ID, drpc.Work); err == nil {
		t.Fatal("已关闭准入仍接受 Work")
	}
	if _, err := f.g.RetainUserBinding(42); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	if len(done) != 0 {
		t.Fatal("断开回调之前退出")
	}
	release()
	for range 2 {
		check(t, wait(t, done))
	}
	f.owner(t, 42, "")
	check(t, f.down.Close())
	members, err := f.Registry.Services(f.ctx, "gate")
	if err != nil || len(members) != 0 {
		t.Fatal(members, err)
	}
	l, err := net.Listen("tcp", addr)
	check(t, err)
	l.Close()
	if err = f.g.Start(f.ctx); err == nil {
		t.Fatal("已关闭的 Gate 被复用")
	}
}

// Hang 与注销共用已取消的操作上下文。下一轮只补注销，不能吞掉首次 Hang 的错误。
func TestGateRetryDeregister(t *testing.T) {
	f := setup(t)
	g := New(f.Options)
	check(t, g.Start(f.ctx))
	stopped, cancel := context.WithCancel(f.ctx)
	cancel()
	if err := g.Shutdown(stopped); !errors.Is(err, ErrDeregistrationPending) || !errors.Is(err, context.Canceled) {
		t.Fatal("未报告注销尚未确认", err)
	}
	if g.current() != drpc.Shut {
		t.Fatal("注销失败阻断物理接入关闭")
	}
	members, err := f.Registry.Services(f.ctx, "gate")
	check(t, err)
	if len(members) != 1 || members[0].State != drpc.Work.String() {
		t.Fatal("未复现 Hang 失败且登记仍存在", members)
	}
	if err := g.Shutdown(stopped); !errors.Is(err, ErrDeregistrationPending) {
		t.Fatal("补注销忽略了已取消的关闭期限", err)
	}
	if err := g.Close(); errors.Is(err, ErrDeregistrationPending) || !errors.Is(err, context.Canceled) {
		t.Fatal("补注销成功后必须保留首次 Hang 诊断", err)
	}
	members, err = f.Registry.Services(f.ctx, "gate")
	check(t, err)
	if len(members) != 0 {
		t.Fatal("补注销仍残留 Gate", members)
	}
}

func TestGateRollback(t *testing.T) {
	f := setup(t)
	reserved, err := net.Listen("tcp", f.Server.Address)
	check(t, err)
	defer reserved.Close()
	f.Server.Address = reserved.Addr().String()
	g := New(f.Options)
	if err = g.Start(f.ctx); err == nil {
		t.Fatal("占用的接入端口仍启动成功")
	}
	rpc, err := net.Listen("tcp", g.rpc.Addr())
	check(t, err)
	rpc.Close()
	check(t, reserved.Close())
	check(t, g.Start(f.ctx))
	check(t, g.Close())
}

// Node 接受 TCP 后不回握手。关闭必须唤醒上行读回调，并回收仍由池持有的拨号。
func TestGateCloseDuringUplink(t *testing.T) {
	f := setup(t)
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	check(t, err)
	defer l.Close()
	f.Connections = 1
	f.node(t, &registry.ServiceInstance{Endpoint: "drpc://" + l.Addr().String(), State: "work", Routes: []registry.Route{{ID: 7}}})
	f.start(t)
	c, raw := f.dial(t, nil)
	check(t, c.Send(client.Message{Route: 7}))
	check(t, l.SetDeadline(time.Now().Add(2*time.Second)))
	peer, err := l.Accept()
	check(t, err)
	defer peer.Close()
	check(t, peer.SetDeadline(time.Now().Add(2*time.Second)))
	r := bufio.NewReader(peer)
	frame, err := drpc.Read(r)
	check(t, err)
	frame.Body.Release()
	if frame.Command != drpc.Handshake {
		t.Fatal(frame.Command)
	}
	done := make(chan error, 1)
	go func() { done <- f.g.Close() }()
	if _, err = r.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatal("拨号未随 Gate 关闭退出", err)
	}
	check(t, wait(t, done))
	wait(t, raw.Done())
	if wait(t, f.failures) != "shutdown" {
		t.Fatal("未记录本地关闭拒绝")
	}
}
