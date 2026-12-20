package client

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/handshake"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func options(t *testing.T, proto network.Protocol) Options {
	t.Helper()
	p, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	return Options{Protocol: proto, Codec: p, DialTimeout: time.Second, WriteTimeout: time.Second, CloseTimeout: time.Second}
}

func listen(t *testing.T, o Options, hooks network.Hooks) string {
	t.Helper()
	s := network.Server{Protocol: o.Protocol, Address: "127.0.0.1:0",
		Options: network.Options{Codec: o.Codec, Hooks: hooks, CloseTimeout: time.Second, WriteTimeout: time.Second}}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
	})
	if o.Protocol == network.WS {
		return "ws://" + s.Addr()
	}
	return s.Addr()
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(3 * time.Second):
		t.Fatal("等待事件超时")
	}
	panic("unreachable")
}

func push(t *testing.T, raw *network.Conn, frame *buffer.Buffer, err error) {
	t.Helper()
	if err != nil {
		t.Error(err)
		return
	}
	if err = raw.Push(frame); err != nil {
		frame.Release()
		t.Error(err)
	}
}

// 服务端收到连接即推送，整个客户端关闭时两个断开回调都要能进入并完成。
func TestEarlyMessageAndClose(t *testing.T) {
	o := options(t, network.WS)
	addr := listen(t, o, network.Hooks{
		Connect: func(raw *network.Conn) {
			b, err := o.Codec.PackMessage(42, 0, buffer.Wrap([]byte("first")))
			push(t, raw, b, err)
		},
		Receive: func(raw *network.Conn, b *buffer.Buffer) { push(t, raw, b, nil) },
	})
	cl := New(t.Context(), o)
	defer cl.Close()
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	disconnect := make(chan struct{}, 2)
	var conns []*Conn
	for i := range 2 {
		events := make(chan string, 3)
		ctx, cancel := context.WithCancel(t.Context())
		c, err := cl.Dial(ctx, addr, Hooks{
			Connect: func() { events <- "connected" },
			Receive: func(m Message) {
				if m.Route != 42 || (m.Seq != 0 && m.Seq != int32(i+1)) {
					t.Errorf("错误消息 %v", m)
				}
				events <- string(m.Data)
			},
			Disconnect: func() { disconnect <- struct{}{}; <-release },
		})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		if err = c.Send(Message{Data: make([]byte, 4097)}); !errors.Is(err, transport.ErrMessageTooLarge) {
			t.Fatal(err)
		}
		if err = c.Send(Message{Route: 42, Seq: int32(i + 1), Data: []byte("echo")}); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"connected", "first", "echo"} {
			if got := wait(t, events); got != want {
				t.Fatalf("期望 %q，收到 %q", want, got)
			}
		}
	}
	done := make(chan struct{})
	go func() { cl.Close(); close(done) }()
	for range conns {
		wait(t, disconnect)
	}
	select {
	case <-done:
		t.Fatal("断开回调尚未结束")
	default:
	}
	if _, err := cl.Dial(t.Context(), addr, Hooks{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	unblock()
	wait(t, done)
	for _, c := range conns {
		wait(t, c.Done())
		if err := c.Send(Message{}); !errors.Is(err, net.ErrClosed) {
			t.Fatal(err)
		}
	}
}

func keys(t *testing.T) (handshake.Signer, handshake.Signer) {
	t.Helper()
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
	return priv, pub
}

func TestSecureClient(t *testing.T) {
	o := options(t, network.KCP)
	priv, pub := keys(t)
	o.Verifier = pub
	server := handshake.NewServer(priv)
	var pending *handshake.Pending
	var session *handshake.Session
	const n = 96
	seen := make(chan int32, n)
	addr := listen(t, o, network.Hooks{
		Handshake: func(raw *network.Conn, b *buffer.Buffer) {
			defer b.Release()
			data, err := o.Codec.ExtractHandshake(b)
			if err != nil {
				t.Error(err)
				return
			}
			if pending == nil {
				var reply []byte
				pending, reply, err = server.Accept(data)
				if err != nil {
					t.Error(err)
					return
				}
				frame, err := o.Codec.PackHandshake(reply)
				push(t, raw, frame, err)
				return
			}
			session, err = server.Confirm(pending, data)
			if err != nil {
				t.Error(err)
				return
			}
			// 空明文和认证失败的密文都不能交付，以紧随其后的合法首条消息作为顺序屏障。
			frame, err := o.Codec.PackMessage(70000, -2, nil)
			push(t, raw, frame, err)
			bad, err := session.SealMessage(nil, []byte("bad"), handshake.ServerToClient, 70000, -1)
			if err != nil {
				t.Error(err)
				return
			}
			bad[len(bad)-1] ^= 1
			frame, err = o.Codec.PackMessage(70000, -1, buffer.Wrap(bad))
			push(t, raw, frame, err)
			body, err := session.SealMessage(nil, []byte("welcome"), handshake.ServerToClient, 70000, 0)
			if err != nil {
				t.Error(err)
				return
			}
			frame, err = o.Codec.PackMessage(70000, 0, buffer.Wrap(body))
			push(t, raw, frame, err)
		},
		Receive: func(_ *network.Conn, b *buffer.Buffer) {
			defer b.Release()
			route, seq, data, err := o.Codec.ExtractMessage(b)
			if session == nil || err != nil {
				t.Errorf("完成帧未先于消息 %v", err)
				return
			}
			body, err := session.OpenMessage(nil, data, handshake.ClientToServer, route, seq)
			if err != nil || route != 70001 || (seq == 0 && len(body) != 0) || (seq != 0 && string(body) != "body") {
				t.Errorf("上行异常 %v", err)
				return
			}
			seen <- seq
		},
	})
	cl := New(t.Context(), o)
	defer cl.Close()
	var events []string
	first := make(chan struct{})
	c, err := cl.Dial(t.Context(), addr, Hooks{
		Connect: func() { events = append(events, "connect") },
		Receive: func(m Message) {
			if m.Route != 70000 || m.Seq != 0 {
				t.Errorf("下行异常 %v", m)
			}
			events = append(events, string(m.Data))
			close(first)
		},
		Disconnect: func() { events = append(events, "disconnect") },
	})
	if err != nil {
		t.Fatal(err)
	}
	wait(t, first)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			msg := Message{Route: 70001, Seq: int32(i)}
			if i != 0 {
				msg.Data = []byte("body")
			}
			if err := c.Send(msg); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	var delivered [n]bool
	for range n {
		seq := wait(t, seen)
		if seq < 0 || seq >= n || delivered[seq] {
			t.Fatalf("上行序号异常 %d", seq)
		}
		delivered[seq] = true
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(events, []string{"connect", "welcome", "disconnect"}) {
		t.Fatal(events)
	}
}

func TestHandshakeInterrupted(t *testing.T) {
	o := options(t, network.TCP)
	priv, pub := keys(t)
	o.Verifier = pub
	server := handshake.NewServer(priv)
	type hello struct {
		raw   *network.Conn
		reply []byte
	}
	received := make(chan hello, 1)
	addr := listen(t, o, network.Hooks{Handshake: func(raw *network.Conn, b *buffer.Buffer) {
		defer b.Release()
		body, err := o.Codec.ExtractHandshake(b)
		if err != nil {
			t.Error(err)
			return
		}
		_, reply, err := server.Accept(body)
		if err != nil {
			t.Error(err)
			return
		}
		received <- hello{raw, reply}
	}})
	for _, tc := range []struct {
		name string
		want error
	}{
		{"key", handshake.ErrInvalidSignature}, {"peer", net.ErrClosed}, {"cancel", context.Canceled}, {"close", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := o
			if tc.name == "key" {
				_, cfg.Verifier = keys(t)
			}
			cl := New(t.Context(), cfg)
			defer cl.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fail := func() { t.Error("握手未成功却交付事件") }
			result := make(chan error, 1)
			go func() {
				_, err := cl.Dial(ctx, addr, Hooks{Connect: fail, Disconnect: fail, Receive: func(Message) { fail() }})
				result <- err
			}()
			h := wait(t, received)
			switch tc.name {
			case "key":
				frame, err := o.Codec.PackMessage(1, 0, buffer.Wrap([]byte("early")))
				push(t, h.raw, frame, err)
				frame, err = o.Codec.PackHandshake(h.reply)
				push(t, h.raw, frame, err)
			case "peer":
				h.raw.Shutdown(true)
			case "cancel":
				cancel()
			case "close":
				cl.Close()
			}
			if err := wait(t, result); !errors.Is(err, tc.want) {
				t.Fatalf("期望 %v，收到 %v", tc.want, err)
			}
			wait(t, h.raw.Done())
		})
	}
}
