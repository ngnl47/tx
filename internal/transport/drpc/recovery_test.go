package drpc

import (
	"bufio"
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

func writeTestFrame(t *testing.T, c net.Conn, b *buffer.Buffer) {
	t.Helper()
	defer b.Release()
	if _, err := c.Write(b.Bytes()); err != nil {
		t.Fatal(err)
	}
}

func readTestFrame(t *testing.T, r *bufio.Reader, cmd Command) Frame {
	t.Helper()
	f, err := Read(r)
	if err != nil || f.Command != cmd || f.Seq == 0 {
		t.Fatal("意外帧", f, err)
	}
	return f
}

// 用同一个逻辑连接的第二次握手验证回执接续。不给第一代重发业务请求的机会。
func TestReconnectResponseCorrelation(t *testing.T) {
	l, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	deadline := time.Now().Add(5 * time.Second)
	l.SetDeadline(deadline)
	opts := clientOptions(Node)
	opts.ConnNum = 1
	opts.DialTimeout = 2 * time.Second
	pool := NewPool(opts)
	defer pool.Close()
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	ready := make(chan *Client, 1)
	go func() {
		c, err := pool.Get(ctx, l.Addr().String())
		if err != nil {
			t.Error(err)
		}
		ready <- c
	}()
	accept := func() (net.Conn, *bufio.Reader, uint64) {
		t.Helper()
		conn, e := l.Accept()
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { conn.Close() })
		conn.SetDeadline(deadline)
		r := reader(conn)
		f := readTestFrame(t, r, Handshake)
		kind, id, epoch, e := DecodeHandshake(f.Body.Bytes())
		f.Body.Release()
		if e != nil || kind != Node || id != opts.ID || epoch == 0 {
			t.Fatal(kind, id, epoch, e)
		}
		writeTestFrame(t, conn, EncodeStatus(Handshake, f.Seq, OK))
		return conn, r, epoch
	}
	first, r, epoch := accept()
	client := <-ready
	if client == nil {
		t.Fatal("首次建连失败")
	}
	result := make(chan error, 1)
	start := func(call context.Context, id int64) uint64 {
		t.Helper()
		go func() { result <- client.Bind(call, id, 101) }()
		f := readTestFrame(t, r, Bind)
		cid, uid, e := DecodeBind(f.Body.Bytes())
		f.Body.Release()
		if e != nil || cid != id || uid != 101 {
			t.Fatal("业务重投或参数不符", cid, uid, e)
		}
		return f.Seq
	}
	seq := start(ctx, 1)
	first.Close()
	second, next, newEpoch := accept()
	if epoch != newEpoch {
		t.Fatal("重连换用了新等待表")
	}
	r = next
	writeTestFrame(t, second, EncodeStatus(Bind, seq, NotFoundSession))
	if !errors.Is(<-result, transport.ErrNotFoundSession) {
		t.Fatal("原命令回执未接续")
	}
	expired, abort := context.WithCancel(ctx)
	late := start(expired, 2)
	abort()
	if !errors.Is(<-result, context.Canceled) {
		t.Fatal("等待未取消")
	}
	current := start(ctx, 3)
	writeTestFrame(t, second, EncodeStatus(Bind, late, InternalError))
	writeTestFrame(t, second, EncodeStatus(Bind, current, OK))
	if err := <-result; err != nil {
		t.Fatal("迟到回执干扰新请求", err)
	}
	wrong := start(ctx, 4)
	writeTestFrame(t, second, EncodeStatus(Unbind, wrong, OK))
	if !errors.Is(<-result, transport.ErrInvalidMessage) {
		t.Fatal("命令不匹配被当作成功")
	}
	// 重连失败时立即唤醒在途等待，不能伪造成功，也不能重新执行一次 Bind。
	start(ctx, 5)
	l.Close()
	second.Close()
	if err := <-result; !errors.Is(err, ErrDisconnected) {
		t.Fatal(err)
	}
}

type blockedReplies struct {
	GateProvider
	calls int
}

func (g *blockedReplies) Push(_ context.Context, _ Session, _ int64, _ bool, b *buffer.Buffer) error {
	b.Release()
	g.calls++
	return nil
}

// 对端只读握手响应，首条回执阻塞在写入，后续填满队列并阻塞接收协程。
func TestServerFullReplyClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		provider := &blockedReplies{}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := &Server{ctx: ctx, gate: provider, opts: QueueOptions{WriteQueueSize: 128}}
		left, right := net.Pipe()
		defer right.Close()
		done := make(chan struct{})
		go func() { server.handle(left); close(done) }()
		writeTestFrame(t, right, EncodeHandshake(1, Node, "a", 1))
		ack := readTestFrame(t, reader(right), Handshake)
		ack.Body.Release()
		for i := range 130 {
			writeTestFrame(t, right, EncodePush(uint64(i+1), User, 10, false, buffer.Wrap([]byte{1})))
			if i == 0 {
				synctest.Wait()
			}
		}
		synctest.Wait()
		if provider.calls != 130 {
			t.Fatal(provider.calls)
		}
		cancel()
		<-done
	})
}
