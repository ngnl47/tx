package oneway

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport/buffer"
)

func TestGenerationConnectFailure(t *testing.T) {
	for _, reason := range []string{"dial", "timeout", "mismatch", "withdraw", "close"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := tellSender(t, 1, testBodyBytes)
				defer s.Close()
				local, peer := net.Pipe()
				defer local.Close()
				defer peer.Close()
				dials := 0
				s.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
					dials++
					switch reason {
					case "dial":
						return nil, io.ErrUnexpectedEOF
					case "timeout":
						time.Sleep(2 * time.Second)
					}
					return local, nil
				}
				start := time.Now()
				target := s.Update(map[string]string{"a": "addr"})["a"]
				body := buffer.Alloc(0, 8)
				body.Share(2)
				defer body.Release()
				if err := target.Send(t.Context(), Frame{Cmd: Tell, Body: body}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				switch reason {
				case "timeout":
					// 拨号消耗的时间不能再给握手续上。
					time.Sleep(handshakeLimit)
				case "mismatch":
					if _, _, err := ServerHandshake(t.Context(), peer, NodeReceiver, "b"); err != ErrTargetMismatch {
						t.Fatalf("同址错代错误 %v", err)
					}
				case "withdraw":
					s.Update(nil)
				case "close":
					s.Close()
				}
				synctest.Wait()
				checkSettled(t, target)
				if dials != 1 || !body.Resize(8) {
					t.Fatalf("建连失败后残留使用权或重投，拨号 %d", dials)
				}
				if reason != "dial" {
					var one [1]byte
					if n, err := peer.Read(one[:]); n != 0 || err != io.EOF {
						t.Fatalf("失败连接仍交付数据 %d %v", n, err)
					}
				}
				if reason != "timeout" && time.Since(start) != 0 {
					t.Fatalf("退役等待了超时 %v", time.Since(start))
				}
			})
		})
	}
}

func TestGenerationPartialWriteAndDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := tellSender(t, 1, testBodyBytes)
		defer s.Close()
		var unknown, discarded atomic.Int32
		s.OnFailure = func(reason string) {
			switch reason {
			case "send_unknown":
				unknown.Add(1)
			case "send_discarded":
				discarded.Add(1)
			default:
				t.Errorf("意外的异步结果 %s", reason)
			}
		}
		peers := make(chan net.Conn, 4)
		dials := 0
		s.dial = func(context.Context, string, string) (net.Conn, error) {
			dials++
			local, peer := net.Pipe()
			peers <- peer
			return local, nil
		}
		view := s.Update(map[string]string{"a": "addr", "b": "fast"})
		target := view["a"]
		body := buffer.Alloc(0, 8)
		const count = 70
		body.Share(count + 1)
		defer body.Release()
		for i := range count {
			if err := target.Send(t.Context(), Frame{Cmd: Tell, Seq: int32(i + 1), Body: body}); err != nil {
				t.Fatal(err)
			}
		}
		peer := <-peers
		if _, _, err := ServerHandshake(t.Context(), peer, NodeReceiver, "a"); err != nil {
			t.Fatal(err)
		}
		// A 只收首帧的部分头，队列中还有下一批。B 仍能独立建连和交付。
		var prefix [7]byte
		if _, err := io.ReadFull(peer, prefix[:]); err != nil {
			t.Fatal(err)
		}
		if body.Resize(8) {
			t.Fatal("写入未完成就归还了正文")
		}
		if err := view["b"].Send(t.Context(), Frame{Cmd: Tell, Seq: 9}); err != nil {
			t.Fatal(err)
		}
		fast := <-peers
		readTell(t, fast, view["b"], 9)
		fast.Close()
		peer.Close()
		synctest.Wait()
		checkSettled(t, target)
		checkSettled(t, view["b"])
		if dials != 2 || !body.Resize(8) {
			t.Fatalf("部分写失败后有残留或重投，拨号 %d", dials)
		}

		// 整批已经提交给向量写操作。剩余六帧仍在队列，不把它们计为写入结果未知。
		if unknown.Load() != 64 || discarded.Load() != 6 {
			t.Fatalf("写入结果未知 %d 帧，未写丢弃 %d 帧", unknown.Load(), discarded.Load())
		}
		// 连接空闲时也须感知 EOF 和意外反向数据，各自只结束本代。
		for i := range 2 {
			seq := int32(count + i + 1)
			if err := target.Send(t.Context(), Frame{Cmd: Tell, Seq: seq}); err != nil {
				t.Fatal(err)
			}
			peer = <-peers
			readTell(t, peer, target, seq)
			synctest.Wait()
			if i == 0 {
				peer.Close()
			} else {
				if _, err := peer.Write([]byte{1}); err != nil {
					t.Fatal(err)
				}
				defer peer.Close()
			}
			synctest.Wait()
			checkSettled(t, target)
			if dials != i+3 {
				t.Fatalf("意外重连，拨号 %d", dials)
			}
		}
	})
}

func TestGenerationLateDialAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := tellSender(t, 1, testBodyBytes)
		old, peer := net.Pipe()
		defer peer.Close()
		next, nextPeer := net.Pipe()
		defer nextPeer.Close()
		resume := make(chan struct{})
		s.dial = func(ctx context.Context, _, addr string) (net.Conn, error) {
			if addr == "new" {
				return next, nil
			}
			<-ctx.Done()
			<-resume
			return old, nil
		}
		oldTarget := s.Update(map[string]string{"a": "old"})["a"]
		body := buffer.Alloc(0, 1)
		body.Share(2)
		defer body.Release()
		if err := oldTarget.Send(t.Context(), Frame{Cmd: Tell, Seq: 1, Body: body}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		newTarget := s.Update(map[string]string{"a": "new"})["a"]
		if err := newTarget.Send(t.Context(), Frame{Cmd: Tell, Seq: 2}); err != nil {
			t.Fatal(err)
		}
		readTell(t, nextPeer, newTarget, 2)
		// 新代慢写会被关闭中断；已离开目录的拨号仍未返回。
		if err := newTarget.Send(t.Context(), Frame{Cmd: Tell, Seq: 3}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		s.Update(nil)
		var closed atomic.Int32
		for range 3 {
			go func() { s.Close(); closed.Add(1) }()
		}
		synctest.Wait()
		if closed.Load() != 0 || body.Resize(1) {
			t.Fatal("关闭未等迟到拨号就返回或提前结清")
		}
		close(resume)
		synctest.Wait()
		if closed.Load() != 3 || !body.Resize(1) || len(s.Update(map[string]string{"a": "old"})) != 0 {
			t.Fatal("并发关闭未全部完成，仍持有缓冲或关闭后重新发布了目标")
		}
		checkSettled(t, oldTarget)
		checkSettled(t, newTarget)
		for _, p := range []net.Conn{peer, nextPeer} {
			var one [1]byte
			if n, err := p.Read(one[:]); n != 0 || err != io.EOF {
				t.Fatalf("关闭后仍有数据 %d %v", n, err)
			}
		}
	})
}

func TestGenerationConcurrentPublicationAndClose(t *testing.T) {
	s := tellSender(t, 4, testBodyBytes)
	s.dial = func(ctx context.Context, _, _ string) (net.Conn, error) { <-ctx.Done(); return nil, ctx.Err() }
	// 拨号始终不成功。每帧要么被本地拒绝，要么被接纳后丢弃一次，不会进入写入阶段。
	var accepted, discarded atomic.Int32
	s.OnFailure = func(reason string) {
		if reason != "send_discarded" {
			t.Errorf("尚未写入却上报 %s", reason)
		}
		discarded.Add(1)
	}
	const workers = 8
	const sends = 256
	body := buffer.Alloc(0, 1)
	body.Share(workers*sends + 3) // 并发提交之外各固定一次接纳和拒绝，保留一份验证归还。
	defer body.Release()
	members := map[string]string{"a": "initial"}
	var current atomic.Pointer[Target]
	var published []*Target
	publish := func(view map[string]string) {
		target := s.Update(view)["a"]
		published = append(published, target)
		current.Store(target)
	}
	publish(members)
	frame := Frame{Cmd: Tell, Target: 1, Body: body}
	if err := current.Load().Send(t.Context(), frame); err != nil {
		t.Fatal(err)
	}
	accepted.Add(1)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			for i := range sends {
				err := current.Load().Send(t.Context(), Frame{Cmd: Tell, Target: int64(i + 1), Body: body})
				if err == nil {
					accepted.Add(1)
				} else if err != net.ErrClosed && err != ErrFull && err != ErrDirectoryUnavailable {
					t.Errorf("意外提交错误 %v", err)
				}
			}
		})
	}
	close(start)
	for range 16 {
		s.Invalidate()
		publish(map[string]string{"a": "changed"})
		s.Update(nil)
		publish(members)
	}
	s.Close()
	wg.Wait()
	if err := current.Load().Send(t.Context(), frame); err != net.ErrClosed {
		t.Fatalf("关闭后提交得到 %v", err)
	}
	for _, target := range published {
		checkSettled(t, target)
	}
	if discarded.Load() != accepted.Load() {
		t.Fatalf("本地接纳 %d 帧，异步丢弃 %d 帧", accepted.Load(), discarded.Load())
	}
	if !body.Resize(1) {
		t.Fatal("并发提交仍有未归还份额")
	}
}
