package packet

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"testing"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

func codec(t *testing.T, cfg Config) *Codec {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// 以下字节来自 due-for-tx 41ca232c 的原生编码器，固定有符号路由、序号及两种字节序。
func TestMessageWire(t *testing.T) {
	for _, tc := range []struct {
		order      binary.ByteOrder
		route, seq int
		wire       string
	}{
		{binary.BigEndian, 1, 0, "0000000400f4aabb"},
		{binary.BigEndian, 1, 1, "0000000500f4eaaabb"},
		{binary.BigEndian, 1, 2, "0000000600f4ffeaaabb"},
		{binary.BigEndian, 1, 4, "0000000800f4ffffffeaaabb"},
		{binary.BigEndian, 2, 0, "0000000500fff4aabb"},
		{binary.BigEndian, 2, 1, "0000000600fff4eaaabb"},
		{binary.BigEndian, 2, 2, "0000000700fff4ffeaaabb"},
		{binary.BigEndian, 2, 4, "0000000900fff4ffffffeaaabb"},
		{binary.BigEndian, 4, 0, "0000000700fffffff4aabb"},
		{binary.BigEndian, 4, 1, "0000000800fffffff4eaaabb"},
		{binary.BigEndian, 4, 2, "0000000900fffffff4ffeaaabb"},
		{binary.BigEndian, 4, 4, "0000000b00fffffff4ffffffeaaabb"},
		{binary.LittleEndian, 1, 0, "0400000000f4aabb"},
		{binary.LittleEndian, 1, 1, "0500000000f4eaaabb"},
		{binary.LittleEndian, 1, 2, "0600000000f4eaffaabb"},
		{binary.LittleEndian, 1, 4, "0800000000f4eaffffffaabb"},
		{binary.LittleEndian, 2, 0, "0500000000f4ffaabb"},
		{binary.LittleEndian, 2, 1, "0600000000f4ffeaaabb"},
		{binary.LittleEndian, 2, 2, "0700000000f4ffeaffaabb"},
		{binary.LittleEndian, 2, 4, "0900000000f4ffeaffffffaabb"},
		{binary.LittleEndian, 4, 0, "0700000000f4ffffffaabb"},
		{binary.LittleEndian, 4, 1, "0800000000f4ffffffeaaabb"},
		{binary.LittleEndian, 4, 2, "0900000000f4ffffffeaffaabb"},
		{binary.LittleEndian, 4, 4, "0b00000000f4ffffffeaffffffaabb"},
	} {
		p := codec(t, Config{Order: tc.order, RouteBytes: tc.route, SeqBytes: tc.seq, BufferBytes: 2})
		raw, err := hex.DecodeString(tc.wire)
		if err != nil {
			t.Fatal(err)
		}
		wantSeq := int32(-22)
		if tc.seq == 0 {
			wantSeq = 0
		}
		for _, reserve := range []int{0, p.MessageHeadroom()} {
			body := buffer.Alloc(reserve, 2)
			copy(body.Bytes(), []byte{0xaa, 0xbb})
			frame, err := p.PackMessage(-12, -22, body)
			if err != nil {
				t.Fatal(err)
			}
			if (frame == body) != (reserve > 0) || !bytes.Equal(frame.Bytes(), raw) {
				t.Fatalf("头部或分段方式错误 %s", tc.wire)
			}
			r, s, data, err := p.ExtractMessage(frame)
			if err != nil || r != -12 || s != wantSeq || !bytes.Equal(data, raw[len(raw)-2:]) {
				t.Fatalf("提取 %x %d %d %v", data, r, s, err)
			}
			r, s, err = p.UnpackMessage(frame)
			if err != nil || r != -12 || s != wantSeq || !bytes.Equal(frame.Bytes(), data) {
				t.Fatalf("解包 %s %v", tc.wire, err)
			}
			frame.Release()
		}
		for split := 1; split < len(raw); split++ {
			frame, h := buffer.Prefix(split, buffer.Wrap(raw[split:]))
			copy(h, raw[:split])
			r, s, data, err := p.ExtractMessage(frame)
			if r != -12 || s != wantSeq || err != nil || !bytes.Equal(data, raw[len(raw)-2:]) || !bytes.Equal(frame.Bytes(), raw) {
				t.Fatalf("切点 %d, %s", split, tc.wire)
			}
			frame.Release()
		}
		for _, reader := range readers(raw) {
			typ, stamp, b, err := p.Read(reader)
			if err != nil || typ != FrameData || stamp != 0 || !bytes.Equal(b.Bytes(), raw) {
				t.Fatalf("读帧 %s %v", tc.wire, err)
			}
			if len(b.Prepend(ReadHeadroom)) != ReadHeadroom {
				t.Fatal("读帧丢失预留区")
			}
			b.Release()
		}
	}
}

func readers(data []byte) []io.Reader {
	return []io.Reader{bytes.NewReader(data), bufio.NewReader(bytes.NewReader(data))}
}

func TestHandshakeHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		order     binary.ByteOrder
		hello, hb string
	}{
		{binary.BigEndian, "0000000401010203", "0000000180"},
		{binary.LittleEndian, "0400000001010203", "0100000080"},
	} {
		p := codec(t, Config{Order: tc.order, RouteBytes: 4, SeqBytes: 4, BufferBytes: 3, HeartbeatTime: true})
		hello, err := p.PackHandshake([]byte{1, 2, 3})
		if err != nil {
			t.Fatal(err)
		}
		defer hello.Release()
		hb := p.PackHeartbeat(false)
		hb.Release()
		timed := p.PackHeartbeat(true)
		defer timed.Release()
		if hex.EncodeToString(hello.Bytes()) != tc.hello || hex.EncodeToString(p.PackHeartbeat(false).Bytes()) != tc.hb {
			t.Fatal("握手或心跳头不匹配")
		}
		if _, _, err = p.ExtractRouteSeq(hello); !errors.Is(err, transport.ErrInvalidMessage) {
			t.Fatal("握手误作业务消息")
		}
		wire := bytes.Join([][]byte{hb.Bytes(), timed.Bytes(), hello.Bytes()}, nil)
		for _, r := range readers(wire) {
			for _, want := range []int64{0, int64(tc.order.Uint64(timed.Bytes()[5:]))} {
				typ, ts, b, err := p.Read(r)
				if err != nil || typ != FrameHeartbeat || ts != want || b != nil {
					t.Fatalf("心跳 %d %d %v", ts, want, err)
				}
			}
			typ, _, b, err := p.Read(r)
			if typ != FrameHandshake || err != nil {
				t.Fatal("连续握手读取失败", err)
			}
			data, err := p.ExtractHandshake(b)
			if err != nil || !bytes.Equal(data, []byte{1, 2, 3}) {
				t.Fatal("握手正文错误")
			}
			b.Release()
		}
	}
}

func TestMessageOwnership(t *testing.T) {
	p := codec(t, Config{Order: binary.BigEndian, RouteBytes: 1, SeqBytes: 1, BufferBytes: 3})
	b := buffer.Alloc(16, 4)
	copy(b.Bytes(), "body")
	if f, err := p.PackMessage(1, 2, b); f != nil || err != transport.ErrMessageTooLarge {
		t.Fatal(err)
	}
	if !b.Slide(1) {
		t.Fatal("失败丢失正文")
	}
	for _, tc := range []struct {
		route, seq int32
		err        error
	}{
		{128, 0, transport.ErrRouteOverflow},
		{-129, 0, transport.ErrRouteOverflow},
		{1, 128, transport.ErrSeqOverflow},
		{1, -129, transport.ErrSeqOverflow},
	} {
		if f, err := p.PackMessage(tc.route, tc.seq, b); f != nil || err != tc.err || string(b.Bytes()) != "ody" {
			t.Fatalf("失败后改变正文 %v", err)
		}
	}
	original := b.Bytes()
	f, err := p.PackMessage(-128, 127, b)
	if err != nil || f == b {
		t.Fatal("不应回填已移动的视图")
	}
	f.Share(2)
	if _, _, err := p.UnpackMessage(f); err == nil {
		t.Fatal("共享帧允许消费式解包")
	}
	f.Release()
	_, _, data, err := p.ExtractMessage(f)
	if err != nil || &data[0] != &original[0] || string(data) != "ody" {
		t.Fatal("复制或提前释放正文")
	}
	f.Release()
}

// 两套已构造的接入协议可以并存，后创建者不改变先创建者的回放解包方式。
func TestCodecIsolation(t *testing.T) {
	lobby := codec(t, Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 1})
	other := codec(t, Config{Order: binary.LittleEndian, RouteBytes: 1, SeqBytes: 0})
	frame, err := lobby.PackMessage(-2147483648, 2147483647, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer frame.Release()
	if _, err := lobby.ExtractHandshake(frame); err != transport.ErrInvalidMessage {
		t.Fatal("业务帧被误认作握手")
	}
	if _, _, err := other.UnpackMessage(frame); err != transport.ErrInvalidMessage {
		t.Fatal("另一套协议接受了错误的包长")
	}
	if r, s, err := lobby.UnpackMessage(frame); err != nil || r != -2147483648 || s != 2147483647 || frame.Len() != 0 {
		t.Fatal("空正文或有符号边界错误", err)
	}
	if _, err := other.PackHandshake([]byte{1}); err != transport.ErrMessageTooLarge {
		t.Fatal("握手正文超限未拒绝")
	}
}

func TestReadErrors(t *testing.T) {
	for _, cfg := range []Config{
		{},
		{Order: binary.BigEndian, RouteBytes: 3},
		{Order: binary.BigEndian, RouteBytes: 2, SeqBytes: -1},
		{Order: binary.LittleEndian, RouteBytes: 4, BufferBytes: -1},
	} {
		if _, err := New(cfg); err == nil {
			t.Fatal("接受非法帧配置")
		}
	}
	p := codec(t, Config{Order: binary.BigEndian, RouteBytes: 1, BufferBytes: 1})
	for _, tc := range []struct {
		wire []byte
		want error
	}{
		{[]byte{0, 0, 0, 0, 0}, transport.ErrInvalidMessage}, {[]byte{0, 0, 0, 2, 128}, transport.ErrInvalidMessage},
		{[]byte{0, 0, 0, 4, 0}, transport.ErrMessageTooLarge}, {[]byte{255, 255, 255, 255, 0}, transport.ErrMessageTooLarge},
		{[]byte{0, 0, 0, 3, 0, 1}, io.ErrUnexpectedEOF},
	} {
		for _, r := range readers(tc.wire) {
			_, _, b, err := p.Read(r)
			if b != nil || !errors.Is(err, tc.want) {
				t.Fatalf("%x %T 得到 %v", tc.wire, r, err)
			}
		}
	}
	// 截断时间戳时，普通读取已消费部分数据，缓冲读取仍在 Peek 整帧。
	short := []byte{0, 0, 0, 9, 128, 1}
	if _, _, _, err := p.Read(bytes.NewReader(short)); err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
	br := bufio.NewReader(bytes.NewReader(short))
	if _, _, _, err := p.Read(br); err != io.EOF || br.Buffered() != len(short) {
		t.Fatalf("缓冲心跳读取错误 %v，剩余 %d", err, br.Buffered())
	}
	for _, raw := range [][]byte{{0, 0, 0, 1, 0}, {0, 0, 0, 1, 0, 1}, {0, 0, 0, 2, 1, 1}, {0, 0, 0, 2, 128, 1}} {
		b := buffer.Wrap(raw)
		if _, _, err := p.UnpackMessage(b); err != transport.ErrInvalidMessage || b.Len() != len(raw) {
			t.Fatalf("非法消息 %x", raw)
		}
		b.Release()
	}
}
