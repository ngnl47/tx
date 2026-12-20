package drpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

const loopback = "127.0.0.1:0"

func clientOptions(k Kind) ClientOptions {
	return ClientOptions{ID: fmt.Sprint("source-", k), Kind: k, ConnNum: 2, DialTimeout: time.Second, CallTimeout: 3 * time.Second}
}

type testNode struct {
	NodeProvider
	events chan string
	hold   chan struct{}
}

func (n *testNode) Deliver(_ context.Context, gid, nid string, cid, uid int64, b *buffer.Buffer) error {
	defer b.Release()
	n.events <- fmt.Sprintf("%s/%s/%d/%d/%s", gid, nid, cid, uid, b.Bytes())
	if string(b.Bytes()) == "hold" {
		<-n.hold
	}
	return nil
}
func (n *testNode) Trigger(_ context.Context, gid string, cid, uid int64, e Event) error {
	n.events <- fmt.Sprintf("%s/%d/%d/%d", gid, cid, uid, e)
	return nil
}
func (n *testNode) GetState() (State, error) { return Busy, nil }

func TestOrderedDeliveryAndPool(t *testing.T) {
	n := &testNode{events: make(chan string, 8), hold: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(n.hold) })
	server, err := ListenNode(loopback, QueueOptions{}, n)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	defer resume()
	if other, err := net.Listen("tcp", server.Addr()); err == nil {
		other.Close()
		t.Fatal("端口未保留")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p := NewPool(clientOptions(Gate))
	defer p.Close()
	clients := make(chan *Client, 16)
	for range cap(clients) {
		go func() {
			c, e := p.Get(ctx, server.Addr())
			if e != nil {
				t.Error(e)
			}
			clients <- c
		}()
	}
	c := <-clients
	for range cap(clients) - 1 {
		if c != <-clients {
			t.Fatal("并发建连重复")
		}
	}
	if c == nil {
		t.Fatal("建连失败")
	}
	check := func(want string) {
		t.Helper()
		select {
		case got := <-n.events:
			if got != want {
				t.Fatal(got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	send := func(cid int64, data string) {
		if err := c.Deliver(ctx, cid, 42, buffer.Wrap([]byte(data))); err != nil {
			t.Fatal(err)
		}
	}
	send(2, "hold")
	check("source-1//2/42/hold")
	if err := c.Trigger(ctx, Disconnected, 2, 42); err != nil {
		t.Fatal(err)
	}
	send(2, "end")
	send(3, "other")
	check("source-1//3/42/other")
	resume()
	check("source-1/2/42/3")
	check("source-1//2/42/end")
	actor, err := Dial(ctx, server.Addr(), clientOptions(Node))
	if err != nil {
		t.Fatal(err)
	}
	if err = actor.Deliver(ctx, 0, 42, buffer.Wrap([]byte("tell"))); err != nil {
		t.Fatal(err)
	}
	check("/source-2/0/42/tell")
	if state, err := actor.GetState(ctx); err != nil || state != Busy {
		t.Fatal(state, err)
	}
	actor.Close()
	p.Close()
	if _, err = p.Get(ctx, server.Addr()); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	if err = server.Close(); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
}

type testGate struct {
	started chan int64
	release chan struct{}
	seen    chan string
}

func (g *testGate) Bind(_ context.Context, cid, uid int64) error {
	if cid == 1 {
		g.started <- uid
		<-g.release
		return transport.ErrNotFoundSession
	}
	return nil
}
func (g *testGate) Push(_ context.Context, k Session, id int64, disconnect bool, b *buffer.Buffer) error {
	defer b.Release()
	g.seen <- fmt.Sprintf("%d/%d/%v/%s", k, id, disconnect, b.Bytes())
	if id == 2 {
		return transport.ErrNotFoundSession
	}
	return nil
}
func (g *testGate) Publish(_ context.Context, name string, disconnect bool, b *buffer.Buffer) (int64, error) {
	defer b.Release()
	g.seen <- name + "/" + string(b.Bytes())
	return 7, nil
}
func (g *testGate) Subscribe(_ context.Context, k Session, ids []int64, name string) error {
	g.seen <- fmt.Sprint(name, ids)
	return nil
}
func (g *testGate) Unsubscribe(_ context.Context, k Session, ids []int64, name string) error {
	g.seen <- fmt.Sprintf("unsubscribe/%d/%v/%s", k, ids, name)
	return nil
}
func (g *testGate) Multicast(_ context.Context, k Session, ids []int64, disconnect bool, b *buffer.Buffer) (int64, error) {
	defer b.Release()
	g.seen <- fmt.Sprintf("multicast/%d/%v/%v/%s", k, ids, disconnect, b.Bytes())
	return 1, nil
}
func (g *testGate) Broadcast(_ context.Context, k Session, disconnect bool, b *buffer.Buffer) (int64, error) {
	defer b.Release()
	g.seen <- fmt.Sprintf("broadcast/%d/%v/%s", k, disconnect, b.Bytes())
	return 77, nil
}
func (g *testGate) Disconnect(_ context.Context, k Session, id int64, force bool) error {
	g.seen <- fmt.Sprintf("disconnect/%d/%d/%v", k, id, force)
	return nil
}
func (g *testGate) Unbind(_ context.Context, uid int64) error {
	g.seen <- fmt.Sprintf("unbind/%d", uid)
	return transport.ErrNotFoundSession
}
func (g *testGate) SetState(state State) error {
	g.seen <- fmt.Sprintf("state/%d", state)
	return nil
}
func (g *testGate) GetState() (State, error)                               { return Work, nil }
func (g *testGate) Stat(context.Context, Session) (int64, error)           { return 12, nil }
func (g *testGate) IsOnline(context.Context, Session, int64) (bool, error) { return true, nil }
func (g *testGate) GetIP(context.Context, Session, int64) (string, error)  { return "127.0.0.1", nil }

func gatePair(t *testing.T) (*testGate, *Server, *Client) {
	t.Helper()
	g := &testGate{started: make(chan int64, 2), release: make(chan struct{}, 2), seen: make(chan string, 16)}
	s, err := ListenGate(loopback, QueueOptions{}, g)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { close(g.release); s.Close() })
	opts := clientOptions(Node)
	opts.ConnNum = 1
	c, err := Dial(t.Context(), s.Addr(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return g, s, c
}

func TestGateCommandsAndOutOfOrderCalls(t *testing.T) {
	g, _, c := gatePair(t)
	ctx := t.Context()
	first := make(chan error, 1)
	go func() { first <- c.Bind(ctx, 1, 42) }()
	if <-g.started != 42 {
		t.Fatal("绑定参数错误")
	}
	if err := c.Bind(ctx, 2, 52); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{1, 2} {
		err := c.Push(ctx, User, id, true, buffer.Wrap([]byte("data")), id == 2)
		if id == 2 && !errors.Is(err, transport.ErrNotFoundSession) || id == 1 && err != nil {
			t.Fatal(id, err)
		}
	}
	if <-g.seen != "2/1/true/data" || <-g.seen != "2/2/true/data" {
		t.Fatal("单播乱序")
	}
	if err := c.Subscribe(ctx, Conn, []int64{14, 15}, "news"); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Publish(ctx, "news", false, buffer.Wrap([]byte("x")), true); err != nil || n != 7 {
		t.Fatal(n, err)
	}
	if <-g.seen != "news[14 15]" || <-g.seen != "news/x" {
		t.Fatal("订阅或发布错误")
	}
	g.release <- struct{}{}
	if !errors.Is(<-first, transport.ErrNotFoundSession) {
		t.Fatal("回执串配")
	}
	if v, e := c.Stat(ctx, User); v != 12 || e != nil {
		t.Fatal(v, e)
	}
	if v, e := c.GetIP(ctx, Conn, 1); v != "127.0.0.1" || e != nil {
		t.Fatal(v, e)
	}
	if v, e := c.IsOnline(ctx, User, 1); !v || e != nil {
		t.Fatal(v, e)
	}
}

// 同一份正文分给两种独立命令。服务端确认返回实际接纳数，不能用目标数代替。
func TestGateSharedPayloadAndControl(t *testing.T) {
	g, _, c := gatePair(t)
	ctx := t.Context()
	body := buffer.Wrap([]byte("body"))
	body.Share(3)
	ids := []int64{42, 43}
	if n, err := c.Multicast(ctx, User, ids, true, body, true); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err := c.Broadcast(ctx, Conn, false, body, true); err != nil || n != 77 {
		t.Fatal(n, err)
	}
	if err := c.Unsubscribe(ctx, User, ids, "news"); err != nil {
		t.Fatal(err)
	}
	if err := c.Disconnect(ctx, Conn, 42, true); err != nil {
		t.Fatal(err)
	}
	if err := c.Unbind(ctx, 43); !errors.Is(err, transport.ErrNotFoundSession) {
		t.Fatal(err)
	}
	if err := c.SetState(ctx, Busy); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"multicast/2/[42 43]/true/body", "broadcast/1/false/body", "unsubscribe/2/[42 43]/news", "disconnect/1/42/true", "unbind/43", "state/2"} {
		if got := <-g.seen; got != want {
			t.Fatalf("命令参数为 %q，期望 %q", got, want)
		}
	}
	// 回执可能先于本地写调用返回。等待写者退出后再检查剩余份额。
	c.Close()
	reclaimed(t, body)
}

func TestTimeoutLateReplyAndClose(t *testing.T) {
	g, s, c := gatePair(t)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Bind(ctx, 1, 42) }()
	<-g.started
	if !errors.Is(<-result, context.DeadlineExceeded) {
		t.Fatal("未按期返回")
	}
	g.release <- struct{}{}
	if err := c.Bind(t.Context(), 2, 52); err != nil {
		t.Fatal(err)
	}
	go func() { result <- c.Bind(t.Context(), 1, 99) }()
	if <-g.started != 99 {
		t.Fatal("超时后重投")
	}
	c.Close()
	if err := <-result; !errors.Is(err, net.ErrClosed) && !errors.Is(err, ErrDisconnected) {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Close() }()
	<-s.ctx.Done()
	select {
	case <-done:
		t.Fatal("控制操作未退出就完成关闭")
	default:
	}
	g.release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
