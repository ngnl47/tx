package oneway

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"time"

	"github.com/ngnl47/tx/internal/transport"
)

// Receiver 限定监听端接受的投递方向，不表示发送方已通过身份认证。
type Receiver byte

const (
	GateReceiver Receiver = iota + 1
	NodeReceiver
)

func (r Receiver) accepts(dir Direction) bool {
	switch r {
	case GateReceiver:
		return dir == NodeToGate
	case NodeReceiver:
		return dir == GateToNode || dir == NodeToNode
	default:
		return false
	}
}

const (
	helloMagic     = "TXGD\x01"
	helloAck       = 0x80
	helloMismatch  = 0x40
	handshakeLimit = 3 * time.Second
)

// ErrTargetMismatch 表示同址监听的实例与发送方选定的实例不一致。
var ErrTargetMismatch = errors.New("oneway: target instance changed")

// ClientHandshake 借用未启用的连接，ctx 继承本代拨号的总期限。
// 成功后可直接在原连接上监视断开，失败由连接所有者关闭。
func ClientHandshake(ctx context.Context, c net.Conn, dir Direction, sourceID, targetID string) error {
	if !dir.Valid() || !validID(sourceID) || !validID(targetID) {
		return transport.ErrInvalidArgument
	}
	return exchangeHello(ctx, c, func() error {
		if err := writeHello(c, byte(dir), sourceID, targetID); err != nil {
			return err
		}
		op, err := readHello(c)
		if err != nil {
			return err
		}
		if op != helloAck|byte(dir) && op != helloMismatch|byte(dir) {
			return transport.ErrInvalidMessage
		}
		actual, err := readID(c)
		if err != nil {
			return err
		}
		if op != helloAck|byte(dir) || actual != targetID {
			return ErrTargetMismatch
		}
		return nil
	})
}

// ServerHandshake 核对版本、方向和实例，成功才交付来源与本代方向。
// 精确读完请求，后续帧留给接收端。握手失败由连接所有者关闭。
func ServerHandshake(ctx context.Context, c net.Conn, receiver Receiver, localID string) (string, Direction, error) {
	if (receiver != GateReceiver && receiver != NodeReceiver) || !validID(localID) {
		return "", 0, transport.ErrInvalidArgument
	}
	var sourceID string
	var dir Direction
	err := exchangeHello(ctx, c, func() error {
		op, err := readHello(c)
		if err != nil {
			return err
		}
		dir = Direction(op)
		if !receiver.accepts(dir) {
			return transport.ErrInvalidMessage
		}
		sourceID, err = readID(c)
		if err != nil {
			return err
		}
		expected, err := readID(c)
		if err != nil {
			return err
		}
		if expected != localID {
			_ = writeHello(c, helloMismatch|op, localID)
			return ErrTargetMismatch
		}
		return writeHello(c, helloAck|op, localID)
	})
	if err != nil {
		return "", 0, err
	}
	return sourceID, dir, nil
}

// 取消时唤醒当前读写。返回前停止或等完回调，成功的连接不留握手期限。
func exchangeHello(ctx context.Context, c net.Conn, exchange func() error) error {
	ctx, cancel := context.WithTimeout(ctx, handshakeLimit)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.SetDeadline(time.Now())
		close(done)
	})
	err := exchange()
	if !stop() {
		<-done
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func validID(id string) bool {
	return len(id) > 0 && len(id) <= math.MaxUint16
}

// 请求按顺序写来源、预期目标，应答只写实际目标。长度按字节计算。
func writeHello(w io.Writer, op byte, ids ...string) error {
	size := len(helloMagic) + 1
	for _, id := range ids {
		size += 2 + len(id)
	}
	b := make([]byte, 0, size)
	b = append(b, helloMagic...)
	b = append(b, op)
	for _, id := range ids {
		b = binary.BigEndian.AppendUint16(b, uint16(len(id)))
		b = append(b, id...)
	}
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}

func readHello(r io.Reader) (byte, error) {
	var h [len(helloMagic) + 1]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, err
	}
	if string(h[:len(helloMagic)]) != helloMagic {
		return 0, transport.ErrInvalidMessage
	}
	return h[len(helloMagic)], nil
}

func readID(r io.Reader) (string, error) {
	var n [2]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return "", err
	}
	size := binary.BigEndian.Uint16(n[:])
	if size == 0 {
		return "", transport.ErrInvalidMessage
	}
	id := make([]byte, size)
	if _, err := io.ReadFull(r, id); err != nil {
		return "", err
	}
	return string(id), nil
}
