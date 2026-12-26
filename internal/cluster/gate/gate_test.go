package gate

import (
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
	"github.com/ngnl47/tx/internal/cluster/gatecmd/gatecmdtest"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/modules/discovery"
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
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ns := "tx-gate-" + rand.Text()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	r, err := membership.Open([]string{etcd}, ns)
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
	f := &fixture{ctx: ctx, db: db, Options: Options{ID: "gate", Address: "127.0.0.1:0", Server: s, Members: r, Locator: l},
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
	commands := gatecmdtest.New(t)
	commands.Serve(t, f.ID, f.g.RegisterCommands)
	var err error
	f.down, err = link.OpenGates(f.ctx, f.Members, f.Locator, link.Options{
		ID: "game", Direction: oneway.NodeToGate, Codec: f.Server.Codec, Connections: f.Connections,
	}, commands.Client)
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
	event    oneway.Event
	seq      int32
	body     string
}

func (f *fixture) node(t *testing.T, m *membership.Member) {
	t.Helper()
	m.ID, m.Name, m.Kind, m.Alias = "n", "node", "node", "game"
	check(t, f.Members.Register(f.ctx, m))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := f.Members.Deregister(ctx, m); err != nil {
			t.Error(err)
		}
	})
}

// 同一 CID 的连接和上行共用选路。远端断开处理阻塞不应拖住本地关闭。
func TestGateEventsAndDelivery(t *testing.T) {
	f := setup(t)
	records, resume := make(chan trace, 16), make(chan struct{})
	receive := func(source string, dir oneway.Direction, frame oneway.Frame) {
		if source != f.ID || dir != oneway.GateToNode {
			t.Errorf("上行身份或方向错误 %s %s", source, dir)
		}
		if frame.Cmd == oneway.Trigger {
			records <- trace{frame.CID, frame.UID, frame.Event, 0, source}
			if frame.Event == oneway.Disconnected {
				<-resume
			}
			return
		}
		defer frame.Body.Release()
		if frame.Cmd != oneway.Uplink || frame.Route != 70001 {
			t.Errorf("上行命令或路由错误 %d %d", frame.Cmd, frame.Route)
		}
		records <- trace{frame.CID, frame.UID, 0, frame.Seq, string(frame.Body.Bytes())}
	}
	s, err := oneway.Prepare("127.0.0.1:0", "n", oneway.NodeReceiver, f.Server.Codec, receive)
	check(t, err)
	s.Start()
	t.Cleanup(func() { close(resume); check(t, s.Close()) })
	f.node(t, &membership.Member{Endpoint: s.Endpoint(), State: "work", Routes: []membership.Route{{ID: 70001, Stateful: true}, {ID: 2, Internal: true}}, Events: []int{1, 2, 3}})
	check(t, f.Locator.BindNode(f.ctx, 42, "game", "n"))
	f.start(t)
	check(t, f.g.register(f.ctx, membership.Busy))
	c, raw := f.dial(t, nil)
	id := raw.ID()
	want := func(rec trace) {
		t.Helper()
		if got := wait(t, records); got != rec {
			t.Fatalf("收到 %+v，期望 %+v", got, rec)
		}
	}
	check(t, f.down.BindGate(f.ctx, f.ID, id, 42))
	want(trace{id, 0, oneway.Connected, 0, f.ID})
	want(trace{id, 42, oneway.Reconnected, 0, f.ID})
	target := link.Target{Kind: oneway.User, ID: 42}
	if host, _, err := net.SplitHostPort(raw.RemoteAddr().String()); err != nil || host != "127.0.0.1" {
		t.Fatal(host, err)
	}
	if online, err := f.down.IsOnline(f.ctx, target); err != nil || !online {
		t.Fatal(online, err)
	}
	if f.g.ConnectionCount() != 1 || f.g.BoundUserCount() != 1 {
		t.Fatal("未计入本地连接及绑定 UID")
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
	check(t, f.g.Disconnect(id))
	want(trace{id, 42, oneway.Disconnected, 0, f.ID})
	wait(t, c.Done())
	if f.g.ConnectionCount() != 0 || f.g.BoundUserCount() != 0 {
		t.Fatal("本地连接或绑定 UID 未释放")
	}
	f.owner(t, 42, "")
	done := make(chan error, 1)
	go func() { done <- f.g.Close() }()
	check(t, wait(t, done))
	late, err := (link.Message{Route: 70001, Data: []byte("late")}).Pack(f.Server.Codec)
	check(t, err)
	if err := f.g.nodes.Deliver(f.ctx, id, 42, 70001, late); !errors.Is(err, net.ErrClosed) {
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
	if state := f.g.current(); state != membership.Hang {
		t.Fatal(state)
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
	members, err := f.Members.Services(f.ctx, "gate")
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
	if g.current() != membership.Shut {
		t.Fatal("注销失败阻断物理接入关闭")
	}
	members, err := f.Members.Services(f.ctx, "gate")
	check(t, err)
	if len(members) != 1 || members[0].State != membership.Work.String() {
		t.Fatal("未复现 Hang 失败且登记仍存在", members)
	}
	if err := g.Shutdown(stopped); !errors.Is(err, ErrDeregistrationPending) {
		t.Fatal("补注销忽略了已取消的关闭期限", err)
	}
	if err := g.Close(); errors.Is(err, ErrDeregistrationPending) || !errors.Is(err, context.Canceled) {
		t.Fatal("补注销成功后必须保留首次 Hang 诊断", err)
	}
	members, err = f.Members.Services(f.ctx, "gate")
	check(t, err)
	if len(members) != 0 {
		t.Fatal("补注销仍残留 Gate", members)
	}
}

// 受管入口准备冲突时，回滚只释放本次监听，不能发起独立注销。
func TestManagedGatePrepareRollback(t *testing.T) {
	f := setup(t)
	directory := discovery.NewServiceDirectory()
	check(t, directory.Replace(nil))
	members := membership.Managed(directory, nil)
	defer members.Close()
	f.Members = members
	entry := membership.Member{ID: f.ID, Kind: "gate"}
	check(t, members.Prepare(entry, nil))
	conflict := members.Prepare(entry, nil)
	g := New(f.Options)
	if err := g.Start(f.ctx); err == nil || conflict == nil || err.Error() != conflict.Error() {
		t.Fatalf("准备失败应只报告原冲突 %v，实际 %v", conflict, err)
	}
	for _, addr := range []string{g.member.Listeners["gate.websocket"], g.listener.Addr()} {
		ln, err := net.Listen("tcp", addr)
		check(t, err)
		check(t, ln.Close())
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
	ln, err := net.Listen("tcp", g.listener.Addr())
	check(t, err)
	check(t, ln.Close())
	check(t, reserved.Close())
	check(t, g.Start(f.ctx))
	check(t, g.Close())
}

// 用正式握手读取请求，故意不把应答交给发送端，维持未完成的冷建连。
type silentHandshake struct{ net.Conn }

func (silentHandshake) Write(p []byte) (int, error) { return len(p), nil }

// 首条请求已接纳但握手未完成。下一条请求仍可被本地拒绝，关闭后应独立核算已接纳帧。
func TestGateCloseDuringUplink(t *testing.T) {
	f := setup(t)
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	check(t, err)
	defer l.Close()
	f.Connections = 1
	f.node(t, &membership.Member{Endpoint: "oneway://" + l.Addr().String(), State: "work", Routes: []membership.Route{{ID: 7}}})
	f.start(t)
	c, raw := f.dial(t, nil)
	check(t, c.Send(client.Message{Route: 7}))
	check(t, l.SetDeadline(time.Now().Add(2*time.Second)))
	peer, err := l.Accept()
	check(t, err)
	defer peer.Close()
	check(t, peer.SetDeadline(time.Now().Add(2*time.Second)))
	source, dir, err := oneway.ServerHandshake(f.ctx, silentHandshake{peer}, oneway.NodeReceiver, "n")
	check(t, err)
	if source != f.ID || dir != oneway.GateToNode {
		t.Fatalf("握手来源或方向错误 %s %s", source, dir)
	}
	check(t, c.Send(client.Message{Route: 999}))
	if got := wait(t, f.failures); got != "route" {
		t.Fatal("握手中仍应处理后续上行", got)
	}
	done := make(chan error, 1)
	go func() { done <- f.g.Close() }()
	if _, err = peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatal("拨号未随 Gate 关闭退出", err)
	}
	check(t, wait(t, done))
	wait(t, raw.Done())
	if got := wait(t, f.failures); got != "send_discarded" || len(f.failures) != 0 {
		t.Fatal("未写出的已接纳帧应只结算一次", got)
	}
}
