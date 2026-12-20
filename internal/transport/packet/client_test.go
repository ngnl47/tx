package packet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"testing"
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
