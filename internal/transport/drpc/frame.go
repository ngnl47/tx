// Package drpc 承载现行集群命令、连接与请求关联，不解释业务正文和客户端确认。
// 来源为 Due internal/transporter/internal，许可见 tx/third_party/due/LICENSE。
package drpc

import (
	"bufio"
	"encoding/binary"
	"io"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// Command 为协议固定编号。请求和响应使用同一个编号。
type Command byte

const (
	Handshake   Command = 1
	Bind        Command = 2
	Unbind      Command = 3
	GetIP       Command = 4
	Stat        Command = 5
	IsOnline    Command = 6
	Disconnect  Command = 7
	Push        Command = 8
	Multicast   Command = 9
	Broadcast   Command = 10
	Publish     Command = 11
	Subscribe   Command = 12
	Unsubscribe Command = 13
	Trigger     Command = 14
	Deliver     Command = 15
	GetState    Command = 16
	SetState    Command = 17
)

const (
	prefixSize   = 4 + 1
	headerSize   = prefixSize + 1 + 8
	heartbeatBit = 0x80
	// MaxFrameSize 包含四字节的长度字段。
	MaxFrameSize = 16 << 20
)

// Frame.Body 只含命令私有部分，调用方负责释放。心跳没有正文。
// Seq 为零表示单向发送，不改变对应的客户端序号。
type Frame struct {
	Command   Command
	Seq       uint64
	Body      *buffer.Buffer
	Heartbeat bool
}

// HeartbeatFrame 是只读心跳的线格式。
const HeartbeatFrame = "\x00\x00\x00\x01\x80"

// Read 在分配前校验长度，允许未知命令交给上层路由按原策略处理。
func Read(r *bufio.Reader) (Frame, error) {
	h, err := r.Peek(prefixSize)
	if err != nil {
		return Frame{}, err
	}
	n := binary.BigEndian.Uint32(h)
	if h[4]&heartbeatBit != 0 {
		if n != 1 {
			return Frame{}, transport.ErrInvalidMessage
		}
		_, _ = r.Discard(prefixSize)
		return Frame{Heartbeat: true}, nil
	}
	if n < headerSize-4 {
		return Frame{}, transport.ErrInvalidMessage
	}
	if n > MaxFrameSize-4 {
		return Frame{}, transport.ErrMessageTooLarge
	}
	_, _ = r.Discard(prefixSize)
	b := buffer.Alloc(0, int(n)-1)
	data := b.Bytes()
	if _, err = io.ReadFull(r, data); err != nil {
		b.Release()
		return Frame{}, err
	}
	f := Frame{Command: Command(data[0]), Seq: binary.BigEndian.Uint64(data[1:]), Body: b}
	b.Slide(headerSize - prefixSize)
	return f, nil
}

// encode 只生成公共头和命令参数。消息正文按原样接管，不解析客户端包或业务载荷。
func encode(cmd Command, seq uint64, params int, body *buffer.Buffer) (*buffer.Buffer, []byte) {
	size := headerSize + params
	total := size + body.Len()
	// 只有单向 Deliver、Push 允许复用预留区。确认请求和多目标投递各持有独立头段。
	var b *buffer.Buffer
	var h []byte
	if seq == 0 && (cmd == Deliver || cmd == Push) {
		b, h = buffer.Prefix(size, body)
	} else {
		b, h = buffer.Header(size, body)
	}
	binary.BigEndian.PutUint32(h, uint32(total-4))
	h[4] = 0
	h[5] = byte(cmd)
	binary.BigEndian.PutUint64(h[6:], seq)
	return b, h[headerSize:]
}

func boolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}
