package oneway

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

func dialReceiver(t *testing.T, s *Server) net.Conn {
	t.Helper()
	u, err := url.Parse(s.Endpoint())
	if err != nil || u.Scheme != "oneway" || u.Host != s.Addr() || u.Port() == "0" {
		t.Fatalf("错误的回环端点 %q，实际监听 %q", s.Endpoint(), s.Addr())
	}
	c, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestServerPrepareRollback(t *testing.T) {
	codec := clientCodec(t, testBodyBytes)
	receive := func(string, Direction, Frame) { t.Error("未公布就收到消息") }
	if _, err := Prepare("127.0.0.1:0", "a", 0, codec, receive); err != transport.ErrInvalidArgument {
		t.Fatalf("错误监听方向未拒绝 %v", err)
	}
	s, err := Prepare("127.0.0.1:0", "a", GateReceiver, codec, receive)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if other, err := Prepare(s.Addr(), "b", GateReceiver, codec, receive); err == nil {
		other.Close()
		t.Fatal("监听冲突应在公布前失败")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s.Start() // 迟到的公布不能重启回滚的监听器。
	next, err := Prepare(s.Addr(), "b", GateReceiver, codec, receive)
	if err != nil {
		t.Fatalf("未启动就回滚后，端口仍被占用 %v", err)
	}
	next.Close()
}

func TestServerReceiveAndClose(t *testing.T) {
	codec := clientCodec(t, testBodyBytes)
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	received := make(chan Frame, 3)
	s, err := Prepare("127.0.0.1:0", "a", NodeReceiver, codec, func(source string, dir Direction, f Frame) {
		if source != "b" || dir != NodeToNode {
			t.Errorf("握手来源或方向错误 %q %v", source, dir)
		}
		received <- f
		if f.Seq == 2 {
			<-resume
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defer release()
	c := dialReceiver(t, s)
	if err := writeHello(c, byte(NodeToNode), "b", "a"); err != nil {
		t.Fatal(err)
	}
	// 尚未公布时，操作系统可完成 TCP 建连，但接收端不能提前通过实例握手。
	if err := c.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := readHello(c); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("公布前握手应等待，得到 %v", err)
	}
	if err := c.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	s.Start()
	s.Start()
	if op, err := readHello(c); err != nil || op != helloAck|byte(NodeToNode) {
		t.Fatalf("公布后应答 %d，错误 %v", op, err)
	}
	if id, err := readID(c); err != nil || id != "a" {
		t.Fatalf("实例 %q，错误 %v", id, err)
	}
	var frames []byte
	for i := 1; i <= 3; i++ {
		b, err := EncodeFrame(NodeToNode, codec, Frame{Cmd: Tell, Seq: int32(i), Body: buffer.Wrap([]byte{byte(i)})})
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, b.Bytes()...)
		b.Release()
	}
	if _, err := c.Write(frames); err != nil {
		t.Fatal(err)
	}
	var held []Frame
	for i := 1; i <= 2; i++ {
		select {
		case f := <-received:
			if f.Seq != int32(i) {
				t.Fatalf("回调顺序错误，预期 %d，收到 %d", i, f.Seq)
			}
			defer f.Body.Release()
			held = append(held, f)
		case <-time.After(5 * time.Second):
			t.Fatalf("等待第 %d 帧超时", i)
		}
	}
	closed := make(chan error, 2)
	for range 2 {
		go func() { closed <- s.Close() }()
	}
	// 两个 Close 都必须等第二次回调结束，第三帧即使已在读缓冲中也不能再交付。
	var one [1]byte
	if _, err := c.Read(one[:]); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("关闭没有中断连接 %v", err)
	}
	select {
	case err := <-closed:
		t.Fatalf("回调未结束就退出 %v", err)
	default:
	}
	release()
	for range 2 {
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	}
	if len(received) != 0 {
		t.Fatal("停服后继续交付后续帧")
	}
	for i, f := range held {
		if got := f.Body.Bytes(); len(got) != 1 || got[0] != byte(i+1) {
			t.Fatalf("连接结束后第 %d 帧内容变化 %x", i+1, got)
		}
	}
}

func TestServerInterruptRead(t *testing.T) {
	for _, stage := range []string{"握手", "空闲", "帧中途"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s := &Server{id: "a", receiver: NodeReceiver, codec: clientCodec(t, testBodyBytes), ctx: ctx}
				s.OnFailure = func(stage string) { t.Errorf("本地关闭误报 %s", stage) }
				local, peer := net.Pipe()
				defer peer.Close()
				done := make(chan struct{})
				go func() {
					s.read(local)
					close(done)
				}()
				if stage != "握手" {
					if err := ClientHandshake(ctx, peer, NodeToNode, "b", "a"); err != nil {
						t.Fatal(err)
					}
				}
				if stage == "帧中途" {
					if _, err := peer.Write([]byte{0, 0, 0, 18, byte(Tell), 0}); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				select {
				case <-done:
					t.Fatal("连接提前结束")
				default:
				}
				start := time.Now()
				cancel()
				<-done
				if time.Since(start) != 0 {
					t.Fatal("退出不应依赖握手超时")
				}
			})
		})
	}
}

func TestServerUnpackFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		want int
	}{
		{"正常断开", nil, 0},
		{"帧头截断", []byte{0, 0, 0}, 1},
		{"帧体截断", []byte{0, 0, 0, 18, byte(Tell), 0}, 1},
		{"错误方向", []byte{0, 0, 0, 19, byte(Trigger), 0}, 1},
		{"超大帧", []byte{1, 0, 0, 18, byte(Tell), 0}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{id: "a", receiver: NodeReceiver, codec: clientCodec(t, testBodyBytes), ctx: t.Context()}
			count := 0
			s.OnFailure = func(stage string) {
				if stage != "unpack" {
					t.Errorf("失败原因错误 %s", stage)
				}
				count++
			}
			local, peer := net.Pipe()
			defer peer.Close()
			done := make(chan struct{})
			go func() {
				s.read(local)
				close(done)
			}()
			if err := ClientHandshake(t.Context(), peer, NodeToNode, "b", "a"); err != nil {
				t.Fatal(err)
			}
			if tc.wire != nil {
				if _, err := peer.Write(tc.wire); err != nil {
					t.Fatal(err)
				}
			}
			peer.Close()
			<-done
			if count != tc.want {
				t.Fatalf("解帧失败计数 %d，预期 %d", count, tc.want)
			}
		})
	}
}
