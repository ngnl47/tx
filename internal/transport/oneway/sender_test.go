package oneway

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

func tellSender(t *testing.T, count, limit int) *Sender {
	t.Helper()
	s, err := NewSender("source", NodeToNode, clientCodec(t, limit), count)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkSettled(t *testing.T, target *Target) {
	t.Helper()
	for i := range target.slots {
		slot := &target.slots[i]
		slot.mu.Lock()
		active, frames, n := slot.active != nil, slot.frames, slot.bytes
		slot.mu.Unlock()
		if active || frames != 0 || n != 0 {
			t.Fatalf("%s 槽 %d 仍有连接 %v，未归还 %d 帧 %d 字节", target.id, i, active, frames, n)
		}
	}
}

func readTell(t *testing.T, c net.Conn, target *Target, seq int32) {
	t.Helper()
	if _, _, err := ServerHandshake(t.Context(), c, NodeReceiver, target.id); err != nil {
		t.Fatal(err)
	}
	f, err := ReadFrame(bufio.NewReader(c), NodeToNode, target.sender.codec)
	if err != nil {
		t.Fatal(err)
	}
	if f.Body != nil {
		defer f.Body.Release()
	}
	if f.Cmd != Tell || f.Seq != seq {
		t.Fatalf("收到命令 %d 序号 %d，预期 Tell %d", f.Cmd, f.Seq, seq)
	}
}

func TestSenderColdQuotaAndIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := tellSender(t, 0, testBodyBytes)
		defer s.Close()
		local, peer := net.Pipe()
		defer peer.Close()
		var coldDials atomic.Int32
		s.dial = func(ctx context.Context, _, addr string) (net.Conn, error) {
			if addr == "fast" {
				return local, nil
			}
			coldDials.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		members := map[string]string{"a": "cold", "b": "fast"}
		view := s.Update(members)
		synctest.Wait()
		if coldDials.Load() != 0 {
			t.Fatal("仅公布目录就开始拨号")
		}

		// 同一热点并发冷投，其他槽空闲也不允许绕行。所有提交须在拨号结束前返回。
		const count = 512
		body := buffer.Alloc(0, 1)
		body.Share(count + 1)
		defer body.Release()
		start := time.Now()
		var accepted, full atomic.Int32
		var wg sync.WaitGroup
		for i := range count {
			wg.Go(func() {
				err := view["a"].Send(t.Context(), Frame{Cmd: Tell, Target: 10, Seq: int32(i + 1), Body: body})
				switch err {
				case nil:
					accepted.Add(1)
				case ErrFull:
					full.Add(1)
				default:
					t.Errorf("意外提交错误 %v", err)
				}
			})
		}
		wg.Wait()
		synctest.Wait()
		if time.Since(start) != 0 || coldDials.Load() != 1 || accepted.Load() != 256 || full.Load() != 256 || body.Resize(1) {
			t.Fatalf("冷建连耗时 %v，拨号 %d、接纳 %d、拒绝 %d", time.Since(start), coldDials.Load(), accepted.Load(), full.Load())
		}
		if err := view["b"].Send(t.Context(), Frame{Cmd: Tell, Seq: 3}); err != nil {
			t.Fatal(err)
		}
		readTell(t, peer, view["b"], 3)
		if time.Since(start) != 0 {
			t.Fatal("另一目标受冷拨号影响")
		}
		s.Close()
		checkSettled(t, view["a"])
		checkSettled(t, view["b"])
		if !body.Resize(1) {
			t.Fatal("拒绝或取消拨号后未归还全部份额")
		}
	})
}

func TestSenderAdmissionAndDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := tellSender(t, 1, testBodyBytes)
		defer s.Close()
		local, peer := net.Pipe()
		defer peer.Close()
		dials := 0
		s.dial = func(context.Context, string, string) (net.Conn, error) { dials++; return local, nil }
		members := map[string]string{"a": "same"}
		target := s.Update(members)["a"]
		reject := func(ctx context.Context, cmd Command, want error) {
			t.Helper()
			body := buffer.Alloc(0, 1)
			body.Share(2)
			defer body.Release()
			if err := target.Send(ctx, Frame{Cmd: cmd, Body: body}); !errors.Is(err, want) || !body.Resize(1) {
				t.Fatalf("拒绝路径错误 %v，预期 %v 且立即归还正文", err, want)
			}
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		reject(canceled, Tell, context.Canceled)
		reject(t.Context(), Uplink, transport.ErrInvalidArgument)
		s.Invalidate()
		reject(t.Context(), Tell, ErrDirectoryUnavailable)
		synctest.Wait()
		if dials != 0 {
			t.Fatal("拒绝后发生拨号")
		}

		s.Update(members)
		if err := target.Send(t.Context(), Frame{Cmd: Tell, Seq: 1}); err != nil {
			t.Fatal(err)
		}
		readTell(t, peer, target, 1)
		s.Invalidate()
		reject(t.Context(), Tell, ErrDirectoryUnavailable)
		if s.Update(members)["a"] != target {
			t.Fatal("暂时失效误作摘除")
		}
		if err := target.Send(t.Context(), Frame{Cmd: Tell, Seq: 2}); err != nil {
			t.Fatal(err)
		}
		f, err := ReadFrame(bufio.NewReader(peer), NodeToNode, s.codec)
		if err != nil || f.Seq != 2 || dials != 1 {
			t.Fatalf("目录恢复后未复用连接，序号 %d 拨号 %d 错误 %v", f.Seq, dials, err)
		}
		if f.Body != nil {
			f.Body.Release()
		}
		s.Update(nil)
		reject(t.Context(), Tell, net.ErrClosed)
		synctest.Wait()
		checkSettled(t, target)
		if len(s.targets) != 0 {
			t.Fatal("已结清的目标仍在目录中")
		}
	})
}

// delayedWrite 模拟首批进入系统调用。即使套接字已关闭，写者也要等到返回才可释放缓冲。
type delayedWrite struct {
	net.Conn
	wroteHello bool
	resume     chan struct{}
}

func (c *delayedWrite) Write(p []byte) (int, error) {
	if !c.wroteHello {
		c.wroteHello = true
		return c.Conn.Write(p)
	}
	<-c.resume
	return len(p) / 2, io.ErrUnexpectedEOF
}

func TestSenderRetiredBytesAndLateWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 4 << 20
		s := tellSender(t, 1, size)
		oldConn, peer := net.Pipe()
		defer peer.Close()
		nextConn, nextPeer := net.Pipe()
		defer nextPeer.Close()
		slow := &delayedWrite{Conn: oldConn, resume: make(chan struct{})}
		dials := 0
		s.dial = func(_ context.Context, _, addr string) (net.Conn, error) {
			dials++
			if addr == "old" {
				return slow, nil
			}
			return nextConn, nil
		}
		old := s.Update(map[string]string{"a": "old"})["a"]
		// 首帧在写，第二帧仍在队列。给新代留出恰好一次空正文 Tell 的空间。
		const remaining = 22
		first, last := buffer.Alloc(0, size), buffer.Alloc(0, size-3*remaining)
		first.Share(2)
		last.Share(2)
		defer first.Release()
		defer last.Release()
		if err := old.Send(t.Context(), Frame{Cmd: Tell, Seq: 1, Body: first}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ServerHandshake(t.Context(), peer, NodeReceiver, "a"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := old.Send(t.Context(), Frame{Cmd: Tell, Seq: 2, Body: last}); err != nil {
			t.Fatal(err)
		}
		over := Frame{Cmd: Tell, Body: buffer.Static([]byte{1})}
		if err := old.Send(t.Context(), over); err != ErrFull {
			t.Fatalf("在途字节未计费 %v", err)
		}
		s.Update(nil)
		next := s.Update(map[string]string{"a": "new"})["a"]
		synctest.Wait()
		if err := next.Send(t.Context(), over); err != ErrFull || first.Resize(size) || last.Resize(1) || dials != 1 {
			t.Fatalf("换代提前归还或重复授予额度，拨号 %d，提交 %v", dials, err)
		}
		// 旧代迟到的写失败不能摘除已在握手的新代，此时两代恰好合计 8 MiB。
		if err := next.Send(t.Context(), Frame{Cmd: Tell, Seq: 3}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := next.Send(t.Context(), Frame{Cmd: Tell}); err != ErrFull || dials != 2 {
			t.Fatalf("两代额度未合并核算，拨号 %d，提交 %v", dials, err)
		}
		close(slow.resume)
		synctest.Wait()
		if !first.Resize(size) || !last.Resize(size-3*remaining) || dials != 2 {
			t.Fatal("部分写退役后未结清，或触发了自动重投")
		}
		readTell(t, nextPeer, next, 3)
		s.Close()
		checkSettled(t, next)
	})
}
