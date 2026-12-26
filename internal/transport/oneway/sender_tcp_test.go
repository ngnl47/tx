package oneway

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func listenSenderTCP(t *testing.T) *net.TCPListener {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func acceptSenderTCP(t *testing.T, ln *net.TCPListener) net.Conn {
	t.Helper()
	if err := ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	conn, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func handshakeSenderTCP(t *testing.T, conn net.Conn, id string, dir Direction) *bufio.Reader {
	t.Helper()
	receiver := NodeReceiver
	if dir == NodeToGate {
		receiver = GateReceiver
	}
	src, got, err := ServerHandshake(t.Context(), conn, receiver, id)
	if err != nil || src != "sender" || got != dir {
		t.Fatalf("%s 握手得到来源 %q，方向 %v，错误 %v", id, src, got, err)
	}
	if err = conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return bufio.NewReader(conn)
}

func expectSenderFrame(t *testing.T, r *bufio.Reader, dir Direction, codec *packet.Codec, want Frame, payload []byte) {
	t.Helper()
	got, err := ReadFrame(r, dir, codec)
	if err != nil {
		t.Fatalf("接收 %+v 失败 %v", want, err)
	}
	var data []byte
	if got.Body != nil {
		defer got.Body.Release()
		data, got.Body = got.Body.Bytes(), nil
	}
	if !reflect.DeepEqual(got, want) || !bytes.Equal(data, payload) {
		t.Fatalf("远端收到 %+v %x，预期 %+v %x", got, data, want, payload)
	}
}

func expectSenderEOF(t *testing.T, r *bufio.Reader) {
	t.Helper()
	if _, err := r.ReadByte(); err != io.EOF {
		t.Fatalf("连接应无多余帧并关闭，读取错误 %v", err)
	}
}

func TestSenderTCPStableOrder(t *testing.T) {
	for _, dir := range []Direction{GateToNode, NodeToNode, NodeToGate} {
		t.Run(dir.String(), func(t *testing.T) {
			ln := listenSenderTCP(t)
			codec := clientCodec(t, testBodyBytes)
			s, err := NewSender("sender", dir, codec, 4)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			members := map[string]string{"peer": ln.Addr().String()}
			target := s.Update(members)["peer"]

			// 先在未握手时提交，超过单批帧数。换路由、序号及登录状态后仍从同一条连接按序读回。
			const n = 130
			var frames [n]Frame
			var bodies [n][]byte
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			for i := range n {
				if s.Update(members)["peer"] != target {
					t.Fatal("重复公布替换了未变化的目标")
				}
				f := Frame{Route: int32(1 + i%3), Seq: int32(i + 1)}
				switch dir {
				case GateToNode:
					f.Cmd, f.CID, f.UID = Uplink, 321, 42
					if i == 0 {
						f = Frame{Cmd: Trigger, CID: 321, Event: Connected}
					} else if i == n-1 {
						f = Frame{Cmd: Trigger, CID: 321, UID: 42, Event: Disconnected}
					}
				case NodeToNode:
					f.Cmd, f.Target = Tell, 987
				case NodeToGate:
					f.Cmd, f.Kind, f.Target = Push, Conn, 321
				}
				frames[i] = f
				if f.Cmd != Trigger {
					bodies[i] = []byte{byte(i)}
					f.Body = buffer.Wrap(bytes.Clone(bodies[i]))
					if dir != NodeToNode {
						f.Body, err = codec.PackMessage(f.Route, f.Seq, f.Body)
						if err != nil {
							t.Fatal(err)
						}
					}
					if dir == NodeToGate {
						bodies[i] = bytes.Clone(f.Body.Bytes())
					}
				}
				if err := target.Send(ctx, f); err != nil {
					t.Fatalf("本地提交第 %d 帧失败 %v", i+1, err)
				}
			}
			cancel() // 已提交的消息不再借用调用方上下文。
			r := handshakeSenderTCP(t, acceptSenderTCP(t, ln), "peer", dir)
			for i := range n {
				expectSenderFrame(t, r, dir, codec, frames[i], bodies[i])
			}
		})
	}
}

func TestSenderTCPSharedBroadcastAndReplacement(t *testing.T) {
	a, b := listenSenderTCP(t), listenSenderTCP(t)
	codec := clientCodec(t, testBodyBytes)
	s, err := NewSender("sender", NodeToGate, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	addrA, addrB := a.Addr().String(), b.Addr().String()
	old := s.Update(map[string]string{"gate-a": addrA, "gate-b": addrB})
	oldA, oldB := old["gate-a"], old["gate-b"]
	data := buffer.Alloc(codec.MessageHeadroom()+packet.ReadHeadroom, 1)
	data.Bytes()[0] = 7
	body, err := codec.PackMessage(12, 9, data)
	if err != nil {
		t.Fatal(err)
	}
	want := Frame{Cmd: Broadcast, Kind: User, Route: 12, Seq: 9}
	payload := bytes.Clone(body.Bytes())
	body.Share(4) // 两个 Gate、一次旧引用拒绝和测试保留的一份。
	defer body.Release()
	f := Frame{Cmd: Broadcast, Kind: User, Body: body}
	if err := oldA.Send(t.Context(), f); err != nil {
		t.Fatalf("向 A 提交广播失败 %v", err)
	}
	// 确认 A 已连接，暂不应答握手。此时才向 B 提交，B 仍能先完成投递。
	connA := acceptSenderTCP(t, a)
	if err := oldB.Send(t.Context(), f); err != nil {
		t.Fatalf("向 B 提交广播失败 %v", err)
	}
	rb := handshakeSenderTCP(t, acceptSenderTCP(t, b), "gate-b", NodeToGate)
	expectSenderFrame(t, rb, NodeToGate, codec, want, payload)
	ra := handshakeSenderTCP(t, connA, "gate-a", NodeToGate)
	expectSenderFrame(t, ra, NodeToGate, codec, want, payload)

	next := s.Update(map[string]string{"gate-new": addrA, "gate-b": addrB})
	if next["gate-b"] != oldB || next["gate-new"] == oldA {
		t.Fatal("同址换代错误地重用了旧目标或替换了其他目标")
	}
	if err := oldA.Send(t.Context(), f); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("旧引用未按退役拒绝提交，得到 %v", err)
	}
	expectSenderEOF(t, ra)
	f.Body, err = codec.PackMessage(12, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	want.Seq = 10
	newPayload := bytes.Clone(f.Body.Bytes())
	if err := next["gate-new"].Send(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	r := handshakeSenderTCP(t, acceptSenderTCP(t, a), "gate-new", NodeToGate)
	expectSenderFrame(t, r, NodeToGate, codec, want, newPayload)
	s.Close()
	expectSenderEOF(t, r)
	expectSenderEOF(t, rb)
	if !body.Resize(len(payload)) || !bytes.Equal(body.Bytes(), payload) {
		t.Fatal("关闭后广播缓冲未恢复独占或正文被改写")
	}
}
