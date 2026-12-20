package drpc

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// 测试者保留一份，只有发送者恰好归还一份后，连续缓冲才允许独占修改。
func tracked() *buffer.Buffer {
	b := buffer.Wrap([]byte("body"))
	b.Share(2)
	return b
}

func reclaimed(t *testing.T, b *buffer.Buffer) {
	t.Helper()
	if !b.Resize(4) {
		t.Fatal("正文没有恰好归还一份")
	}
	b.Release()
}

func waitingClient(t *testing.T) (*Client, net.Conn) {
	t.Helper()
	c := &Client{slots: make([]slot, 1)}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	s := &c.slots[0]
	s.client = c
	s.outbox = newOutbox(QueueOptions{WriteQueueSize: 4096})
	s.online = true
	s.pending = make(map[uint64]chan Frame)
	left, right := net.Pipe()
	c.wg.Go(func() { s.exchange(c.ctx, left, true, func(ctx context.Context) { <-ctx.Done() }) })
	t.Cleanup(func() { c.Close(); right.Close() })
	return c, right
}

// 首批正在写、确认帧仍在队列、对端停止读取，模拟旧 DRPC 的两项反例。
func TestCloseFullAndConfirmedOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := waitingClient(t)
		c.opts.CallTimeout = time.Second
		ctx := t.Context()
		push := func() *buffer.Buffer {
			b := tracked()
			if err := c.Push(ctx, User, 9, false, b, true); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			if b.Resize(4) {
				t.Fatal("超时提前回收正文")
			}
			return b
		}
		writing := push()
		queued := push()
		q := c.slots[0].queue
		if len(q) != 1 {
			t.Fatal("未形成一条写入中、一条排队")
		}
		for range cap(q) - 1 {
			if err := c.Deliver(ctx, 9, 0, buffer.Wrap([]byte("x"))); err != nil {
				t.Fatal(err)
			}
		}
		limited, cancel := context.WithCancel(ctx)
		aborted := tracked()
		result := make(chan error, 1)
		go func() { result <- c.Deliver(limited, 9, 0, aborted) }()
		synctest.Wait()
		cancel()
		if !errors.Is(<-result, context.Canceled) {
			t.Fatal("队满时取消无效")
		}
		reclaimed(t, aborted)
		extra := tracked()
		go func() { result <- c.Push(ctx, User, 9, false, extra, true) }()
		synctest.Wait()
		if len(q) != 4096 || len(c.slots[0].pending) != 1 {
			t.Fatal("未达到关闭前提")
		}
		c.Close()
		if !errors.Is(<-result, net.ErrClosed) || len(q) != 0 || len(c.slots[0].pending) != 0 {
			t.Fatal("关闭没有解除队列或回执等待")
		}
		for _, b := range []*buffer.Buffer{writing, queued, extra} {
			reclaimed(t, b)
		}
		late := tracked()
		if !errors.Is(c.Deliver(ctx, 9, 0, late), net.ErrClosed) {
			t.Fatal("关闭后接纳")
		}
		reclaimed(t, late)
	})
}

func TestTimeoutDoesNotRecallFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, remote := waitingClient(t)
		c.opts.CallTimeout = time.Second
		b := tracked()
		if err := c.Push(t.Context(), User, 42, true, b, true); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if b.Resize(4) {
			t.Fatal("写者未完成已经回收")
		}
		f, err := Read(reader(remote))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Body.Release()
		kind, id, disconnect, err := DecodePush(f.Body)
		if err != nil || f.Seq == 0 || kind != User || id != 42 || !disconnect || string(f.Body.Bytes()) != "body" {
			t.Fatal("在途投递损坏", err)
		}
		synctest.Wait()
		reclaimed(t, b)
	})
}

func TestReplyQueueTimeoutAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s := &Server{ctx: ctx, replies: map[peer]*retained{}}
		k := peer{Node, "n", 1}
		q := newOutbox(QueueOptions{WriteTimeout: time.Second})
		for i := range cap(q.queue) {
			q.queue <- EncodeStatus(Bind, uint64(i+1), OK)
		}
		b := tracked()
		if !errors.Is(q.submit(ctx, ctx, b), ErrWriteTimeout) {
			t.Fatal("未限制队满等待")
		}
		reclaimed(t, b)
		s.retain(k, q)
		dst := newOutbox(QueueOptions{})
		s.resume(ctx, peer{Node, "n", 2}, dst)
		if len(dst.queue) != 0 {
			t.Fatal("串代恢复")
		}
		s.resume(ctx, k, dst)
		if len(dst.queue) != cap(q.queue) || len(s.replies) != 0 {
			t.Fatal("未恢复原回执")
		}
		dst.discard()
		for range 2 {
			q = newOutbox(QueueOptions{})
			q.queue <- EncodeStatus(Bind, 1, OK)
			s.retain(k, q)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if len(s.replies) != 0 || len(q.queue) != 0 {
			t.Fatal("过期回执未释放")
		}
	})
}

func TestColdHandshakeExit(t *testing.T) {
	for _, closePool := range []bool{false, true} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		opts := clientOptions(Node)
		opts.ConnNum = 1
		if closePool {
			opts.DialTimeout = 0
		} else {
			opts.DialTimeout = 150 * time.Millisecond
		}
		p := NewPool(opts)
		done := make(chan error, 1)
		go func() { _, err := p.Get(t.Context(), l.Addr().String()); done <- err }()
		conn, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		l.Close()
		conn.SetDeadline(time.Now().Add(3 * time.Second))
		f, err := Read(reader(conn))
		if err != nil {
			t.Fatal(err)
		}
		f.Body.Release()
		if closePool {
			p.Close()
		}
		select {
		case err := <-done:
			if closePool && !errors.Is(err, net.ErrClosed) && !errors.Is(err, context.Canceled) || !closePool && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("冷握手未退出")
		}
		p.Close()
		if _, err = conn.Read(make([]byte, 1)); err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("未关闭对端")
		}
		conn.Close()
	}
}

func TestDecodeFailureReleases(t *testing.T) {
	s := &Server{gate: &testGate{}}
	for _, cmd := range []Command{Push, Deliver, Subscribe, 255} {
		b := tracked()
		if s.dispatch(peer{Node, "n", 1}, Frame{Command: cmd, Seq: 1, Body: b}) != nil {
			t.Fatal("拒绝时伪造确认")
		}
		reclaimed(t, b)
	}
	c := &Client{}
	b := tracked()
	if _, err := c.Multicast(t.Context(), User, make([]int64, 65536), false, b, true); !errors.Is(err, transport.ErrInvalidArgument) {
		t.Fatal(err)
	}
	reclaimed(t, b)
}
