package packet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// 统一正文上限同时约束发送和原生读取，长度头超限时无需读取正文。
func TestNativeBodyLimit(t *testing.T) {
	codec, err := NewClientCodec(128)
	if err != nil {
		t.Fatal(err)
	}
	b, err := codec.PackMessage(410, 1, buffer.Wrap(make([]byte, 128)))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if b.Len() != 141 {
		t.Fatalf("完整帧大小=%d", b.Len())
	}
	_, _, got, err := codec.Read(bytes.NewReader(b.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	got.Release()
	body := buffer.Wrap(make([]byte, 129))
	defer body.Release()
	if _, err = codec.PackMessage(410, 1, body); !errors.Is(err, transport.ErrMessageTooLarge) {
		t.Fatalf("超限发送=%v", err)
	}
	header := make([]byte, 5)
	binary.BigEndian.PutUint32(header, 9+129)
	if _, _, _, err = codec.Read(bytes.NewReader(header)); !errors.Is(err, transport.ErrMessageTooLarge) {
		t.Fatalf("只收到超限长度头=%v", err)
	}
}

// 接收方可以只借到固定头，也可能看到正文甚至下一帧。序号只从头部读取。
func TestClientHeaderView(t *testing.T) {
	c, err := NewClientCodec(17)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := c.PackMessage(-7, 99, buffer.Wrap([]byte{1, 2, 3}))
	if err != nil {
		t.Fatal(err)
	}
	defer frame.Release()
	h := frame.Bytes()
	for _, view := range [][]byte{h[:ClientHeaderBytes], h} {
		route, seq, err := c.ExtractHeader(view, len(h))
		if route != -7 || seq != 99 || err != nil {
			t.Fatal(route, seq, err)
		}
	}
	if _, _, err := c.ExtractHeader(h[:ClientHeaderBytes-1], len(h)); err != transport.ErrInvalidMessage {
		t.Fatal("接受了不完整的业务帧头")
	}
}
