package network

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/handshake"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func options(t *testing.T) Options {
	t.Helper()
	p, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 8192, HeartbeatTime: true})
	if err != nil {
		t.Fatal(err)
	}
	return Options{Codec: p, WriteTimeout: time.Second, CloseTimeout: time.Second}
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(4 * time.Second):
		t.Fatal("等待事件超时")
	}
	panic("unreachable")
}

func push(t *testing.T, c *Conn, b *buffer.Buffer, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Push(b); err != nil {
		b.Release()
		t.Fatal(err)
	}
}

func TestAdmissionAndOrdering(t *testing.T) {
	for _, proto := range []Protocol{WS, KCP, TCP} {
		t.Run(string(proto), func(t *testing.T) {
			o := options(t)
			s := Server{Options: o, Protocol: proto, Address: "127.0.0.1:0"}
			cl := Client{Options: o, Protocol: proto, DialTimeout: time.Second}
			connected := make(chan *Conn, 1)
			disconnected := make(chan int64, 1)
			received := make(chan int32, 8)
			heartbeats := make(chan int64, 1)
			var ready atomic.Bool
			s.Hooks.Connect = func(c *Conn) {
				connected <- c
				if err := c.Bind(42); err != nil {
					t.Error(err)
				}
			}
			s.Hooks.Disconnect = func(c *Conn) { disconnected <- c.ID() }
			s.Hooks.Receive = func(c *Conn, b *buffer.Buffer) {
				if c.UID() != 42 {
					t.Error("接入回调尚未完成")
				}
				if err := c.Push(b); err != nil {
					b.Release()
					t.Error(err)
				}
			}
			cl.Hooks.Connect = func(*Conn) { ready.Store(true) }
			cl.Hooks.Heartbeat = func(_ *Conn, ts int64) { heartbeats <- ts }
			cl.Hooks.Receive = func(_ *Conn, b *buffer.Buffer) {
				defer b.Release()
				route, seq, data, err := o.Codec.ExtractMessage(b)
				if !ready.Load() || route != -2 || err != nil || !bytes.Equal(data, []byte("hello")) {
					t.Errorf("回包错误 %v", err)
				}
				received <- seq
			}
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			addr := s.Addr()
			if addr == s.Address {
				t.Fatal("端口未分配")
			}
			if proto == WS {
				addr = "ws://" + addr
			}
			c, err := cl.Dial(t.Context(), addr)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(true)
			push(t, c, o.Codec.PackHeartbeat(false), nil)
			peer := wait(t, connected)
			if wait(t, heartbeats) == 0 {
				t.Fatal("心跳未回传时间戳")
			}
			if err := peer.CloseIf(peer.ID() + 1); !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
			for i := range int32(8) {
				b, err := o.Codec.PackMessage(-2, i, buffer.Wrap([]byte("hello")))
				push(t, c, b, err)
			}
			for i := range int32(8) {
				if got := wait(t, received); got != i {
					t.Fatalf("收到 %d，预期 %d", got, i)
				}
			}
			if err := s.Stop(); err != nil {
				t.Fatal(err)
			}
			if wait(t, disconnected) != peer.ID() || peer.State() != Closed {
				t.Fatal("关闭未等待断开回调")
			}
			b := buffer.Wrap([]byte("retained"))
			defer b.Release()
			if err := peer.Push(b); !errors.Is(err, net.ErrClosed) || !b.Slide(1) {
				t.Fatal("拒绝时错误归还了正文", err)
			}
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestKCPHandshake(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	priv, err := handshake.PrivateKey(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	if err != nil {
		t.Fatal(err)
	}
	pub, err := handshake.PublicKey(pem.EncodeToMemory(&pem.Block{Type: "RSA PUBLIC KEY", Bytes: x509.MarshalPKCS1PublicKey(&key.PublicKey)}))
	if err != nil {
		t.Fatal(err)
	}
	server, client := handshake.NewServer(priv), handshake.NewClient(pub)
	o := options(t)
	s := Server{Options: o, Protocol: KCP, Address: "127.0.0.1:0"}
	cl := Client{Options: o, Protocol: KCP}
	type incoming struct {
		peer *Conn
		data []byte
	}
	up, down := make(chan incoming, 2), make(chan incoming, 2)
	hook := func(ch chan incoming) func(*Conn, *buffer.Buffer) {
		return func(c *Conn, b *buffer.Buffer) {
			defer b.Release()
			v, err := o.Codec.ExtractHandshake(b)
			if err != nil {
				t.Error(err)
				return
			}
			ch <- incoming{c, bytes.Clone(v)}
		}
	}
	s.Hooks.Handshake = hook(up)
	cl.Hooks.Handshake = hook(down)
	messages := make(chan *buffer.Buffer, 2)
	recv := func(_ *Conn, b *buffer.Buffer) { messages <- b }
	s.Hooks.Receive = recv
	cl.Hooks.Receive = recv
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	c, err := cl.Dial(t.Context(), s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(true)
	send := func(c *Conn, data []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		b, err := o.Codec.PackHandshake(data)
		push(t, c, b, err)
	}
	hello, err := client.Hello()
	send(c, hello, err)
	first := wait(t, up)
	pending, reply, err := server.Accept(first.data)
	send(first.peer, reply, err)
	cs, finish, err := client.Handle(wait(t, down).data)
	send(c, finish, err)
	ss, err := server.Confirm(pending, wait(t, up).data)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		peer             *Conn
		sender, receiver *handshake.Session
		dir              handshake.Direction
	}{
		{c, cs, ss, handshake.ClientToServer}, {first.peer, ss, cs, handshake.ServerToClient},
	} {
		sealed, err := tc.sender.SealMessage(nil, []byte("message"), tc.dir, 70000, -1)
		if err != nil {
			t.Fatal(err)
		}
		b, err := o.Codec.PackMessage(70000, -1, buffer.Wrap(sealed))
		push(t, tc.peer, b, err)
		frame := wait(t, messages)
		route, seq, data, err := o.Codec.ExtractMessage(frame)
		if err != nil {
			t.Fatal(err)
		}
		plain, err := tc.receiver.OpenMessage(nil, data, tc.dir, route, seq)
		frame.Release()
		if err != nil || string(plain) != "message" {
			t.Fatal(err)
		}
	}
}

func TestWebSocketAdmission(t *testing.T) {
	o := options(t)
	s := Server{Options: o, Protocol: WS, Address: "127.0.0.1:0", CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "https://game.example" }}
	s.Hooks.Receive = func(c *Conn, b *buffer.Buffer) {
		if c.Push(b) != nil {
			b.Release()
		}
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	url := "ws://" + s.Addr()
	if _, r, err := websocket.DefaultDialer.Dial(url, nil); err == nil || r == nil || r.StatusCode != 403 {
		t.Fatal("来源未拒绝", err)
	}
	c, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": {"https://game.example"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if err = c.WriteMessage(websocket.TextMessage, []byte("ignored")); err != nil {
		t.Fatal(err)
	}
	frame, err := o.Codec.PackMessage(12, 23, buffer.Wrap([]byte("hello")))
	if err != nil {
		t.Fatal(err)
	}
	defer frame.Release()
	if err = c.WriteMessage(websocket.BinaryMessage, append(frame.Bytes(), 1, 2)); err != nil {
		t.Fatal(err)
	}
	if typ, data, err := c.ReadMessage(); err != nil || typ != websocket.BinaryMessage || !bytes.Equal(data, frame.Bytes()) {
		t.Fatal(err)
	}
	if err = c.WriteMessage(websocket.BinaryMessage, []byte{0xff, 0xff, 0xff, 0xff, 0}); err != nil {
		t.Fatal(err)
	}
	var timeout net.Error
	if _, _, err = c.ReadMessage(); err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatal("未立即拒绝超限帧", err)
	}
}

func TestStopClosesPendingHTTPUpgrade(t *testing.T) {
	s := Server{Options: options(t), Protocol: WS, Address: "127.0.0.1:0"}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err = c.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\n")); err != nil {
		t.Fatal(err)
	}
	if err = s.Stop(); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if _, err = c.Read(b[:]); err == nil {
		t.Fatal("HTTP 未关闭")
	} else if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal(err)
	}
}

func TestNativePushQueueTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := options(t)
		conn, other := net.Pipe()
		defer other.Close()
		c := newConn(1, stream(conn), &o, true)
		c.send = make(chan *buffer.Buffer, 1)
		first := buffer.Wrap([]byte("first"))
		push(t, c, first, nil)
		second := buffer.Wrap([]byte("second"))
		defer second.Release()
		start := time.Now()
		if err := c.Push(second); err != ErrWriteTimeout || time.Since(start) != o.WriteTimeout || !second.Slide(1) || c.State() != Open {
			t.Fatal("超时没有保留所有权和连接", err)
		}
		(<-c.send).Release()
		o.WriteTimeout = 0
		held := buffer.Wrap([]byte("held"))
		held.Share(2)
		defer held.Release()
		push(t, c, held, nil)
		go c.run()
		synctest.Wait()
		if held.Slide(1) {
			t.Fatal("写入尚未完成就归还了缓冲")
		}
		queued := buffer.Wrap([]byte("queued"))
		queued.Share(2)
		defer queued.Release()
		push(t, c, queued, nil)
		blocked := make(chan error, 1)
		go func() { blocked <- c.Push(second) }()
		synctest.Wait()
		c.Shutdown(false)
		if err := <-blocked; err != net.ErrClosed || !second.Slide(1) {
			t.Fatal("等待准入未取消", err)
		}
		<-c.done
		if !held.Slide(1) || !queued.Slide(1) {
			t.Fatal("写失败或遗留队列没有正确归还")
		}
	})
}

// 同时覆盖发送排水和断开顺序。读取协程仍持有接入上下文时，不能执行 Disconnect。
func TestDrainBeforeDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer b.Close()
		o := options(t)
		start, release := make(chan struct{}), make(chan struct{})
		disconnected := make(chan struct{})
		o.Hooks.Connect = func(*Conn) { close(start); <-release }
		o.Hooks.Disconnect = func(*Conn) { close(disconnected) }
		c := newConn(8, stream(a), &o, true)
		go c.run()
		<-start
		body := buffer.Wrap([]byte("last"))
		body.Share(2)
		defer body.Release()
		push(t, c, body, nil)
		c.Shutdown(false)
		data, err := io.ReadAll(b)
		if err != nil || string(data) != "last" {
			t.Fatal("已接纳消息没有排水", string(data), err)
		}
		synctest.Wait()
		select {
		case <-disconnected:
			t.Fatal("接入回调尚未完成")
		default:
		}
		close(release)
		<-c.Done()
		if !body.Slide(1) {
			t.Fatal("写者未正确归还")
		}
		select {
		case <-disconnected:
		default:
			t.Fatal("未等到断开回调")
		}
	})
}

func TestAuthorizeDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer b.Close()
		o := options(t)
		o.AuthorizeTimeout = time.Second
		c := newConn(1, stream(a), &o, true)
		go c.run()
		synctest.Wait()
		if err := c.Bind(42); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		if c.State() != Open {
			t.Fatal("授权未取消超时")
		}
		if err := c.Unbind(); err != nil {
			t.Fatal(err)
		}
		<-c.Done()
		if c.UID() != 0 || c.State() != Closed {
			t.Fatal("解绑后未重新检查超时")
		}
	})
}

func TestListenerRollback(t *testing.T) {
	for _, proto := range []Protocol{WS, TCP, KCP} {
		t.Run(string(proto), func(t *testing.T) {
			first := Server{Options: options(t), Protocol: proto, Address: "127.0.0.1:0"}
			if err := first.Start(); err != nil {
				t.Fatal(err)
			}
			defer first.Stop()
			second := Server{Options: options(t), Protocol: proto, Address: first.Addr()}
			if err := second.Start(); err == nil {
				_ = second.Stop()
				t.Fatal("重复监听成功")
			}
			if err := first.Stop(); err != nil {
				t.Fatal(err)
			}
			if err := second.Start(); err != nil {
				t.Fatal("失败后不能重新监听", err)
			}
			if err := second.Stop(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
