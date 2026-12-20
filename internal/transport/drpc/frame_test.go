package drpc

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// 固定 due-for-tx 41ca232c 的协议输出。用旧实现的字节验证新解码器，避免仅依赖自回环。
func TestCommandWire(t *testing.T) {
	const seq = 0x0102030405060708
	ids := []int64{11, -22}
	message := func() *buffer.Buffer { return buffer.Wrap([]byte{0xaa, 0xbb}) }
	must := func(b *buffer.Buffer, err error) *buffer.Buffer {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, tc := range []struct {
		cmd               Command
		request, response *buffer.Buffer
		reqHex, resHex    string
	}{
		{Handshake, EncodeHandshake(seq, Node, "node", 99), EncodeStatus(Handshake, seq, OK),
			"0000001700010102030405060708026e6f64650000000000000063", "0000000c000101020304050607080000"},
		{Bind, EncodeBind(seq, 11, -22), EncodeStatus(Bind, seq, NotFoundSession),
			"0000001a00020102030405060708000000000000000bffffffffffffffea", "0000000c000201020304050607080001"},
		{Unbind, EncodeUnbind(seq, -22), EncodeStatus(Unbind, seq, NotFoundSession),
			"0000001200030102030405060708ffffffffffffffea", "0000000c000301020304050607080001"},
		{GetIP, EncodeTarget(GetIP, seq, User, 11), EncodeIP(seq, OK, "::ffff:192.0.2.1"),
			"000000130004010203040506070802000000000000000b", "00000010000401020304050607080000c0000201"},
		{Stat, EncodeStat(seq, Conn), EncodeCount(Stat, seq, OK, 0),
			"0000000b0005010203040506070801", "0000000c000501020304050607080000"},
		{IsOnline, EncodeTarget(IsOnline, seq, User, 11), EncodeOnline(seq, NotFoundSession, false),
			"000000130006010203040506070802000000000000000b", "0000000d00060102030405060708000100"},
		{Disconnect, EncodeDisconnect(seq, Conn, 11, true), EncodeStatus(Disconnect, seq, OK),
			"000000140007010203040506070801000000000000000b01", "0000000c000701020304050607080000"},
		{Push, EncodePush(seq, User, 11, true, message()), EncodeStatus(Push, seq, NotFoundSession),
			"000000160008010203040506070802000000000000000b01aabb", "0000000c000801020304050607080001"},
		{Multicast, must(EncodeMulticast(seq, Conn, ids, true, message())), EncodeCount(Multicast, seq, OK, 23),
			"0000002000090102030405060708010002000000000000000bffffffffffffffea01aabb", "000000140009010203040506070800000000000000000017"},
		{Broadcast, EncodeBroadcast(seq, User, false, message()), EncodeCount(Broadcast, seq, NotFoundSession, 23),
			"0000000e000a01020304050607080200aabb", "0000000c000a01020304050607080001"},
		{Publish, must(EncodePublish(seq, "频道", true, message())), EncodeCount(Publish, seq, OK, 22),
			"00000014000b010203040506070806e9a291e9819301aabb", "00000014000b010203040506070800000000000000000016"},
		{Subscribe, must(EncodeSubscription(Subscribe, seq, Conn, ids, "频道")), EncodeStatus(Subscribe, seq, OK),
			"00000023000c0102030405060708010002000000000000000bffffffffffffffeae9a291e98193", "0000000c000c01020304050607080000"},
		{Unsubscribe, must(EncodeSubscription(Unsubscribe, seq, User, ids, "频道")), EncodeStatus(Unsubscribe, seq, NotFoundSession),
			"00000023000d0102030405060708020002000000000000000bffffffffffffffeae9a291e98193", "0000000c000d01020304050607080001"},
		{Trigger, EncodeTrigger(seq, Disconnected, 11, -22), EncodeStatus(Trigger, seq, InternalError),
			"0000001b000e010203040506070803000000000000000bffffffffffffffea", "0000000c000e01020304050607080002"},
		{Deliver, EncodeDeliver(seq, 11, -22, message()), EncodeStatus(Deliver, seq, NotFoundSession),
			"0000001c000f0102030405060708000000000000000bffffffffffffffeaaabb", "0000000c000f01020304050607080001"},
		{GetState, EncodeGetState(seq), EncodeState(seq, OK, Work),
			"0000000a00100102030405060708", "0000000d00100102030405060708000001"},
		{SetState, EncodeSetState(seq, Busy), EncodeStatus(SetState, seq, OK),
			"0000000b0011010203040506070802", "0000000c001101020304050607080000"},
	} {
		t.Run(fmt.Sprint(tc.cmd), func(t *testing.T) {
			req := checkWire(t, tc.cmd, seq, tc.request, tc.reqHex)
			res := checkWire(t, tc.cmd, seq, tc.response, tc.resHex)
			data := req.Bytes()
			ok := false
			switch tc.cmd {
			case Handshake:
				k, id, epoch, err := DecodeHandshake(data)
				ok = err == nil && k == Node && id == "node" && epoch == 99
			case Bind:
				cid, uid, err := DecodeBind(data)
				ok = err == nil && cid == 11 && uid == -22
			case Unbind:
				uid, err := DecodeUnbind(data)
				ok = err == nil && uid == -22
			case GetIP, IsOnline:
				kind, target, err := DecodeTarget(data)
				ok = err == nil && kind == User && target == 11
			case Stat:
				kind, err := DecodeStat(data)
				ok = err == nil && kind == Conn
			case Disconnect:
				kind, id, force, err := DecodeDisconnect(data)
				ok = err == nil && kind == Conn && id == 11 && force
			case Push:
				kind, id, drop, err := DecodePush(req)
				ok = err == nil && kind == User && id == 11 && drop
			case Multicast:
				kind, targets, drop, err := DecodeMulticast(req)
				ok = err == nil && kind == Conn && slices.Equal(targets, ids) && drop
			case Broadcast:
				kind, drop, err := DecodeBroadcast(req)
				ok = err == nil && kind == User && !drop
			case Publish:
				channel, drop, err := DecodePublish(req)
				ok = err == nil && channel == "频道" && drop
			case Subscribe, Unsubscribe:
				kind, targets, channel, err := DecodeSubscription(data)
				want := Conn
				if tc.cmd == Unsubscribe {
					want = User
				}
				ok = err == nil && kind == want && slices.Equal(targets, ids) && channel == "频道"
			case Trigger:
				event, cid, uid, err := DecodeTrigger(data)
				ok = err == nil && event == Disconnected && cid == 11 && uid == -22
			case Deliver:
				cid, uid, err := DecodeDeliver(req)
				ok = err == nil && cid == 11 && uid == -22
			case GetState:
				ok = DecodeGetState(data) == nil
			case SetState:
				state, err := DecodeSetState(data)
				ok = err == nil && state == Busy
			}
			if !ok {
				t.Fatalf("命令参数错误 %x", data)
			}
			switch tc.cmd {
			case Push, Multicast, Broadcast, Publish, Deliver:
				if !bytes.Equal(req.Bytes(), []byte{0xaa, 0xbb}) {
					t.Fatal("未保留内层消息")
				}
			}
			checkResponse(t, tc.cmd, res.Bytes())
		})
	}
	short := checkWire(t, Trigger, seq, EncodeTrigger(seq, Connected, 11, 0), "00000013000e010203040506070801000000000000000b")
	if e, c, u, err := DecodeTrigger(short.Bytes()); err != nil || e != Connected || c != 11 || u != 0 {
		t.Fatal("无 UID 事件", err)
	}
	ip6 := checkWire(t, GetIP, seq, EncodeIP(seq, OK, "2001:db8::2"), "0000001c00040102030405060708000020010db8000000000000000000000002")
	if code, ip, err := DecodeIP(ip6.Bytes()); err != nil || code != OK || ip != "2001:db8::2" {
		t.Fatal("IPv6 地址错误", err)
	}
}

func checkWire(t *testing.T, cmd Command, seq uint64, out *buffer.Buffer, want string) *buffer.Buffer {
	t.Helper()
	defer out.Release()
	raw, err := hex.DecodeString(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), raw) {
		t.Fatalf("编码 %x，期望 %s", out.Bytes(), want)
	}
	f, err := Read(bufio.NewReader(bytes.NewReader(raw)))
	if err != nil || f.Command != cmd || f.Heartbeat || f.Seq != seq || f.Body == nil {
		t.Fatalf("公共头 %v %v", f, err)
	}
	t.Cleanup(f.Body.Release)
	return f.Body
}

func checkResponse(t *testing.T, cmd Command, data []byte) {
	t.Helper()
	want := OK
	switch cmd {
	case Bind, Unbind, IsOnline, Push, Broadcast, Unsubscribe, Deliver:
		want = NotFoundSession
	case Trigger:
		want = InternalError
	}
	switch cmd {
	case Stat, Multicast, Broadcast, Publish:
		code, n, err := DecodeCount(data)
		total := map[Command]uint64{Multicast: 23, Publish: 22}
		if err != nil || code != want || n != total[cmd] {
			t.Fatalf("计数回执 %d %d %v", code, n, err)
		}
	case GetIP:
		code, ip, err := DecodeIP(data)
		if code != want || err != nil || ip != "192.0.2.1" {
			t.Fatalf("地址回执 %d %s %v", code, ip, err)
		}
	case IsOnline:
		code, online, err := DecodeOnline(data)
		if code != want || err != nil || online {
			t.Fatalf("在线回执 %d %t %v", code, online, err)
		}
	case GetState:
		code, state, err := DecodeState(data)
		if code != want || err != nil || state != Work {
			t.Fatalf("状态回执 %d %d %v", code, state, err)
		}
	default:
		if code, err := DecodeStatus(data); err != nil || code != want {
			t.Fatalf("状态码 %d %v", code, err)
		}
	}
}

func TestReadBoundary(t *testing.T) {
	if hex.EncodeToString([]byte(HeartbeatFrame)) != "0000000180" {
		t.Fatal("心跳格式变化")
	}
	r := bufio.NewReader(bytes.NewReader([]byte(HeartbeatFrame + HeartbeatFrame)))
	for range 2 {
		if f, err := Read(r); err != nil || !f.Heartbeat || f.Body != nil {
			t.Fatal("连续心跳", err)
		}
	}
	for _, tc := range []struct {
		header []byte
		err    error
	}{
		{[]byte{0, 0, 0, 2, 128}, transport.ErrInvalidMessage},
		{[]byte{0, 0, 0, 9, 0}, transport.ErrInvalidMessage},
		{[]byte{0, 255, 255, 253, 0}, transport.ErrMessageTooLarge},
		{[]byte{255, 255, 255, 255, 0}, transport.ErrMessageTooLarge},
		{[]byte{0, 0, 0, 10, 0, 1}, io.ErrUnexpectedEOF},
	} {
		f, err := Read(bufio.NewReader(bytes.NewReader(tc.header)))
		if !errors.Is(err, tc.err) || f.Body != nil {
			t.Fatalf("非法外层帧 %x %v", tc.header, err)
		}
	}
}

func TestMalformedCommand(t *testing.T) {
	for _, tc := range []struct {
		cmd  Command
		data []byte
	}{
		{Publish, []byte{2, 1, 2}},
		{Multicast, []byte{1, 0xff, 0xff, 1}},
		{Multicast, []byte{1, 0, 0}},
		{Push, make([]byte, 9)},
		{Deliver, make([]byte, 15)},
		{Broadcast, []byte{2}},
	} {
		b := buffer.Wrap(tc.data)
		var err error
		switch tc.cmd {
		case Publish:
			_, _, err = DecodePublish(b)
		case Multicast:
			_, _, _, err = DecodeMulticast(b)
		case Push:
			_, _, _, err = DecodePush(b)
		case Deliver:
			_, _, err = DecodeDeliver(b)
		case Broadcast:
			_, _, err = DecodeBroadcast(b)
		}
		if err != transport.ErrInvalidMessage || b.Len() != len(tc.data) {
			t.Fatalf("错误参数被消费 %d %v", tc.cmd, err)
		}
		b.Release()
	}
}

func TestResponseErrors(t *testing.T) {
	if ResultCode(nil) != OK || OK.Err() != nil {
		t.Fatal("成功回执变为失败")
	}
	if ResultCode(fmt.Errorf("session: %w", transport.ErrNotFoundSession)) != NotFoundSession || NotFoundSession.Err() != transport.ErrNotFoundSession {
		t.Fatal("会话缺失原因丢失")
	}
	if ResultCode(io.EOF) != InternalError || Code(99).Err() != transport.ErrUnknownError {
		t.Fatal("未知错误应返回失败")
	}
	if _, err := DecodeStatus([]byte{0, 0, 1}); err != transport.ErrInvalidMessage {
		t.Fatal("普通回执不应接受多余字段")
	}
	if _, _, err := DecodeCount([]byte{0, 0, 1}); err != transport.ErrInvalidMessage {
		t.Fatal("不应接受截断的计数")
	}
	if _, _, err := DecodeIP([]byte{0, 0, 1}); err != transport.ErrInvalidMessage {
		t.Fatal("不应接受截断的地址")
	}
}
