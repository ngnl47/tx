package drpc

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func TestConfirmedPushKeepsSeparateHeader(t *testing.T) {
	b := buffer.Alloc(PushHeadroom, 4)
	copy(b.Bytes(), "body")
	f := EncodePush(9, User, 44, false, b)
	defer f.Release()
	if f == b {
		t.Fatal("确认推送原地改写了正文")
	}
}

func TestTransportOwnership(t *testing.T) {
	p, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte{0, 0xfe, 0x7c, 0xff}
	out, err := p.PackMessage(-1024, 87, buffer.Wrap(data))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()

	// 模拟 Gate 收包、上行投递、接收端拆掉传输头和客户端包头。
	for _, tc := range []struct {
		cmd     Command
		reserve int
	}{{Deliver, DeliverHeadroom}, {Push, PushHeadroom}} {
		for _, pooled := range []bool{true, false} {
			var input *buffer.Buffer
			if pooled {
				_, _, input, err = p.Read(bufio.NewReader(bytes.NewReader(out.Bytes())))
				if err != nil {
					t.Fatal(err)
				}
				if tc.reserve > packet.ReadHeadroom {
					t.Fatal("接收预留区不够")
				}
			} else {
				input = buffer.Wrap(out.Bytes())
			}
			var sent *buffer.Buffer
			if tc.cmd == Deliver {
				sent = EncodeDeliver(0, 23, 42, input)
			} else {
				sent = EncodePush(0, User, 42, true, input)
			}
			if (sent == input) != pooled {
				t.Fatal("未按预留空间选择原地或分段")
			}
			var wire bytes.Buffer
			sent.VisitBytes(func(part []byte) bool { wire.Write(part); return true })
			sent.Release()
			got, err := Read(bufio.NewReader(&wire))
			if err != nil || got.Command != tc.cmd || got.Seq != 0 || got.Heartbeat {
				t.Fatal("传输头错误", err)
			}
			b := got.Body
			if tc.cmd == Deliver {
				if cid, uid, err := DecodeDeliver(b); err != nil || cid != 23 || uid != 42 {
					t.Fatal("投递参数错误", err)
				}
			} else {
				if kind, id, drop, err := DecodePush(b); err != nil || kind != User || id != 42 || !drop {
					t.Fatal("推送参数错误", err)
				}
			}
			if !bytes.Equal(b.Bytes(), out.Bytes()) {
				t.Fatal("客户端帧发生改变")
			}
			if r, s, err := p.UnpackMessage(b); err != nil || r != -1024 || s != 87 || !bytes.Equal(b.Bytes(), data) {
				t.Fatal("内外层序号或正文错误", err)
			}
			b.Release()
		}
	}
}

func TestRejectedHeaderRetainsPayload(t *testing.T) {
	b := buffer.Alloc(64, 4)
	defer b.Release()
	copy(b.Bytes(), "body")
	if f, err := EncodePublish(0, string(make([]byte, math.MaxUint8+1)), false, b); err != transport.ErrInvalidArgument || f != nil {
		t.Fatal(err)
	}
	if f, err := EncodeMulticast(0, Conn, make([]int64, math.MaxUint16+1), false, b); err != transport.ErrInvalidArgument || f != nil {
		t.Fatal(err)
	}
	if string(b.Bytes()) != "body" || b.Prepend(64) == nil {
		t.Fatal("拒绝后正文和头部空间应仍归调用方")
	}
}
