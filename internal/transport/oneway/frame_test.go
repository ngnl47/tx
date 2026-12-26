package oneway

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

const testBodyBytes = 1 << 20

func clientCodec(t *testing.T, limit int) *packet.Codec {
	t.Helper()
	c, err := packet.NewClientCodec(limit)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// 发送侧用实际的客户端编码器。返回独立字节，发送缓冲释放后再交给接收方。
func encodeWire(t *testing.T, c *packet.Codec, dir Direction, f Frame, data []byte) []byte {
	t.Helper()
	if len(data) != 0 {
		f.Body = buffer.Wrap(data)
	}
	if dir != NodeToNode && f.Cmd != Trigger {
		packed, err := c.PackMessage(f.Route, f.Seq, f.Body)
		if err != nil {
			t.Fatal(err)
		}
		f.Body = packed
	}
	wire, err := EncodeFrame(dir, c, f)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Release()
	if len(data) > 0 && wire.Contiguous() {
		t.Fatal("分段正文被展平")
	}
	return bytes.Clone(wire.Bytes())
}

func rejectWire(t *testing.T, c *packet.Codec, dir Direction, data []byte, want error) {
	t.Helper()
	got, err := ReadFrame(bufio.NewReader(bytes.NewReader(data)), dir, c)
	if !errors.Is(err, want) || got.Body != nil {
		t.Fatalf("方向 %d，收到 %d B，错误 %v，预期 %v，交出正文 %t", dir, len(data), err, want, got.Body != nil)
	}
}

// 手写七组大端字节，避免同源编码与解码的错误互相抵消。
func TestFrameWire(t *testing.T) {
	const client = "0000000b00fffffffe7fffffff00ff"
	c := clientCodec(t, testBodyBytes)
	for _, tc := range []struct {
		dir  Direction
		f    Frame
		wire string
	}{
		{GateToNode, Frame{Cmd: Uplink, CID: 0x0102030405060708}, "00000021100001020304050607080000000000000000" + client},
		{GateToNode, Frame{Cmd: Trigger, CID: 1, Event: Reconnected}, "000000130e000200000000000000010000000000000000"},
		{NodeToNode, Frame{Cmd: Tell, Target: 0x0102030405060708}, "0000001411000102030405060708fffffffe7fffffff00ff"},
		{NodeToGate, Frame{Cmd: Push, Target: 5, Kind: Conn, Disconnect: true}, "0000001a0801010000000000000005" + client},
		{NodeToGate, Frame{Cmd: Multicast, Kind: User, Targets: []int64{1, 2}, Disconnect: true}, "00000024090102000200000000000000010000000000000002" + client},
		{NodeToGate, Frame{Cmd: Broadcast, Kind: Conn}, "000000120a0001" + client},
		{NodeToGate, Frame{Cmd: Publish, Channel: "中"}, "000000150b0003e4b8ad" + client},
	} {
		f := tc.f
		var data []byte
		if f.Cmd != Trigger {
			f.Route, f.Seq = -2, math.MaxInt32
			data = []byte{0, 0xff}
		}
		want, err := hex.DecodeString(tc.wire)
		if err != nil {
			t.Fatal(err)
		}
		if wire := encodeWire(t, c, tc.dir, f, data); !bytes.Equal(wire, want) {
			t.Fatalf("命令 %d 实际 %x，预期 %x", f.Cmd, wire, want)
		}
		if tc.dir == NodeToGate {
			data, _ = hex.DecodeString(client)
		}
		r := bufio.NewReaderSize(iotest.OneByteReader(bytes.NewReader(bytes.Repeat(want, 2))), 16)
		for range 2 {
			got, err := ReadFrame(r, tc.dir, c)
			if err != nil || (got.Body == nil) != (f.Cmd == Trigger) {
				t.Fatal(f.Cmd, err)
			}
			if got.Body != nil {
				if !bytes.Equal(got.Body.Bytes(), data) {
					t.Fatalf("命令 %d 正文或客户端帧不符", f.Cmd)
				}
				got.Body.Release()
				got.Body = nil
			}
			if !reflect.DeepEqual(got, f) {
				t.Fatalf("实际 %+v，预期 %+v", got, f)
			}
		}
		if _, err := ReadFrame(r, tc.dir, c); err != io.EOF {
			t.Fatal("完整帧结束后应正常断开", err)
		}

		for _, dir := range []Direction{0, GateToNode, NodeToNode, NodeToGate} {
			if dir != tc.dir {
				rejectWire(t, c, dir, want[:6], transport.ErrInvalidMessage)
			}
		}
		for stop := 1; stop < len(want); stop++ {
			rejectWire(t, c, tc.dir, want[:stop], io.ErrUnexpectedEOF)
		}
		want[5] = 2
		rejectWire(t, c, tc.dir, want[:6], transport.ErrInvalidMessage)
		if tc.dir != NodeToGate {
			want[5] = 1
			rejectWire(t, c, tc.dir, want[:6], transport.ErrInvalidMessage)
		}
	}
}

func TestFrameLimits(t *testing.T) {
	c := clientCodec(t, testBodyBytes)
	for dir, want := range map[Direction]int{GateToNode: 1048611, NodeToNode: 1048598, NodeToGate: 1572878} {
		n, err := MaxFrameBytes(dir, testBodyBytes)
		if err != nil || n != want {
			t.Fatal(dir, n, err)
		}
		if _, err = MaxFrameBytes(dir, math.MaxInt); err != transport.ErrMessageTooLarge {
			t.Fatal("未检查长度溢出", dir, err)
		}
	}
	if _, err := MaxFrameBytes(0, 1); err != transport.ErrInvalidArgument {
		t.Fatal("接受了非法方向")
	}
	ids := make([]int64, 65535)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for _, tc := range []struct {
		dir  Direction
		f    Frame
		head int
	}{
		{GateToNode, Frame{Cmd: Uplink, CID: 1, UID: 2}, 35},
		{NodeToNode, Frame{Cmd: Tell, Target: 3}, 22},
		{NodeToGate, Frame{Cmd: Push, Kind: User, Target: 1}, 28},
		{NodeToGate, Frame{Cmd: Multicast, Kind: Conn, Targets: ids}, 524302},
		{NodeToGate, Frame{Cmd: Broadcast, Kind: User}, 20},
		{NodeToGate, Frame{Cmd: Publish, Channel: strings.Repeat("中", 85)}, 275},
	} {
		var wire bytes.Buffer
		for _, n := range []int{testBodyBytes, 0, 17} {
			data := bytes.Repeat([]byte{0xcc}, n)
			b := encodeWire(t, c, tc.dir, tc.f, data)
			if len(b) != tc.head+n {
				t.Fatal(tc.f.Cmd, len(b))
			}
			wire.Write(b)
		}
		r := bufio.NewReaderSize(&wire, 64<<10)
		for _, n := range []int{testBodyBytes, 0, 17} {
			got, err := ReadFrame(r, tc.dir, c)
			if err != nil || got.Body == nil {
				t.Fatal(tc.f.Cmd, err)
			}
			defer got.Body.Release()
			data := got.Body.Bytes()
			if tc.dir == NodeToGate {
				data = data[packet.ClientHeaderBytes:]
			} else if n == testBodyBytes && (!got.Body.Resize(n) || got.Body.Resize(n+1)) {
				t.Fatal("正文未独占或跨越了池化容量等级", tc.f.Cmd)
			}
			if !bytes.Equal(data, bytes.Repeat([]byte{0xcc}, n)) {
				t.Fatalf("命令 %d 正文有误，长度 %d", tc.f.Cmd, len(data))
			}
			got.Body = nil
			if !reflect.DeepEqual(got, tc.f) {
				t.Fatal("元信息不符", tc.f.Cmd)
			}
		}
		f := tc.f
		f.Body = buffer.Alloc(0, testBodyBytes+1)
		if tc.dir != NodeToNode {
			var err error
			f.Body, err = clientCodec(t, testBodyBytes+1).PackMessage(0, 0, f.Body)
			if err != nil {
				t.Fatal(err)
			}
		}
		if encoded, err := EncodeFrame(tc.dir, c, f); err != transport.ErrMessageTooLarge || encoded != nil {
			t.Fatal("接受了超限正文", f.Cmd, err)
		}
	}
}

// 只交付能够判明越界的前缀，不能先分配并等待完整正文。
func TestFrameMalformed(t *testing.T) {
	c := clientCodec(t, 17)
	for _, tc := range []struct {
		dir    Direction
		header string
	}{
		{GateToNode, "0000001f0f00"}, // 旧 Deliver
		{NodeToGate, "000000000800"},
		{NodeToGate, "0000001a0900020000"}, // 空列表
		{NodeToGate, "0000001a0900020002"}, // 只放得下一个目标
		{NodeToGate, "000000110b0000"},
		{NodeToGate, "000000110b0002"},
		{NodeToGate, "000000100a000000000009000000000000000000"}, // 非法广播范围
		{NodeToGate, "000000100a000100000008000000000000000000"}, // 内层长度不符
		{NodeToGate, "000000210a000100000009000000000000000000"}, // 仅有头部，内外长度已矛盾
		{NodeToGate, "000000100a000100000009800000000000000000"}, // 心跳
		{GateToNode, "000000130e000000000000000000010000000000000000"},
		{GateToNode, "000000140e00"}, // 事件不带正文
	} {
		h, err := hex.DecodeString(tc.header)
		if err != nil {
			t.Fatal(err)
		}
		rejectWire(t, c, tc.dir, h, transport.ErrInvalidMessage)
	}
	// 不能将剩余目标列表或频道空间用于正文。
	rejectWire(t, c, NodeToGate, []byte{0, 0, 0, 44, 9, 0, 2, 0, 1}, transport.ErrMessageTooLarge)
	rejectWire(t, c, NodeToGate, []byte{0, 0, 0, 35, 11, 0, 1}, transport.ErrMessageTooLarge)
	rejectWire(t, c, NodeToNode, []byte{255, 255, 255, 255, 17, 0}, transport.ErrMessageTooLarge)
	up := encodeWire(t, c, GateToNode, Frame{Cmd: Uplink, CID: 17}, make([]byte, 17))
	up[26] = 1
	rejectWire(t, c, GateToNode, up[:35], transport.ErrInvalidMessage)
	up[26] = 0
	binary.BigEndian.PutUint32(up[22:], 25)
	rejectWire(t, c, GateToNode, up[:35], transport.ErrInvalidMessage)
	binary.BigEndian.PutUint32(up, 49)
	rejectWire(t, c, GateToNode, up[:6], transport.ErrMessageTooLarge)
}

func TestFrameOwnership(t *testing.T) {
	c := clientCodec(t, 17)
	client, err := c.PackMessage(-5, 42, buffer.Wrap([]byte("hello")))
	if err != nil {
		t.Fatal(err)
	}
	wire := bytes.Clone(client.Bytes())
	client.Release()
	kind, _, body, err := c.Read(bytes.NewReader(wire))
	if err != nil || kind != packet.FrameData {
		t.Fatal(kind, err)
	}
	f, err := EncodeFrame(GateToNode, c, Frame{Cmd: Uplink, CID: 7, Body: body})
	if err != nil || f != body || !f.Contiguous() || !bytes.Equal(f.Bytes()[22:], wire) {
		t.Fatal("原接入帧加头不符", err)
	}
	f.Release()
	// 在途、被拒绝的发送者和检查方各持有一份。共享后即使有预留区，也不允许原地改写。
	body = buffer.Alloc(packet.ReadHeadroom, len(wire))
	copy(body.Bytes(), wire)
	body.Share(3)
	a, err := EncodeFrame(NodeToGate, c, Frame{Cmd: Broadcast, Kind: User, Body: body})
	if err != nil || a.Contiguous() {
		t.Fatal("共享帧被改写", err)
	}
	if _, err = EncodeFrame(NodeToGate, c, Frame{Cmd: Publish, Body: body}); err == nil || body.Resize(len(wire)) {
		t.Fatal("在途份额提前释放")
	}
	a.Release()
	if !body.Resize(len(wire)) || !bytes.Equal(body.Bytes(), wire) {
		t.Fatal("内容或归还不符")
	}
	defer body.Release()
	for _, bad := range []Frame{
		{Cmd: Multicast, Kind: User, Targets: make([]int64, 65536)},
		{Cmd: Multicast, Kind: User}, {Cmd: Publish, Channel: strings.Repeat("中", 86)},
		{Cmd: Push, Kind: 3}, {Cmd: 255}, {Cmd: Uplink}, {Cmd: Tell},
	} {
		body.Share(2)
		bad.Body = body
		if b, err := EncodeFrame(NodeToGate, c, bad); err != transport.ErrInvalidArgument || b != nil || !body.Resize(len(wire)) {
			t.Fatal("拒绝时未归还恰好一份", bad.Cmd, err)
		}
	}
}
