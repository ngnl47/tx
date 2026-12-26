package oneway

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// Command 是单向协议固定编号。上行与内部投递各有命令，不依靠 CID 推断方向。
type Command byte

const (
	Push      Command = 8
	Multicast Command = 9
	Broadcast Command = 10
	Publish   Command = 11
	Trigger   Command = 14
	Uplink    Command = 16
	Tell      Command = 17
)

// Frame 的 CID、UID 是上行或事件来源。Target 是 Tell 的实体或 Push 的目标。
// 上行发送时 Body 为客户端业务帧，接收时拆出 Route、Seq，只交出正文。
// 下行始终保留完整客户端业务帧。Tell 直接携带 Route、Seq 和正文，Trigger 没有正文。
type Frame struct {
	Cmd        Command
	Kind       Session
	Event      Event
	Disconnect bool
	Route, Seq int32
	CID, UID   int64
	Target     int64
	Targets    []int64
	Channel    string
	Body       *buffer.Buffer
}

const commonBytes = 6 // 大端剩余长度、命令、标志。

// fixed 包含公共头和命令固定字段，extra 是变长字段的最大长度。
// client 是随帧发送的客户端业务头。三者均不占业务正文额度。
type layout struct {
	dir    Direction
	fixed  int
	extra  int
	client int
}

var layouts = [256]layout{
	Uplink:    {GateToNode, 22, 0, packet.ClientHeaderBytes},
	Trigger:   {GateToNode, 23, 0, 0},
	Tell:      {NodeToNode, 22, 0, 0},
	Push:      {NodeToGate, 15, 0, packet.ClientHeaderBytes},
	Multicast: {NodeToGate, 9, 8 * MaxTargets, packet.ClientHeaderBytes},
	Broadcast: {NodeToGate, 7, 0, packet.ClientHeaderBytes},
	Publish:   {NodeToGate, 7, MaxChannelBytes, packet.ClientHeaderBytes},
}

// MaxFrameBytes 供装配时校验本方向额度。返回整帧长度，四字节长度字段只编码其后字节数。
func MaxFrameBytes(dir Direction, bodyBytes int) (int, error) {
	if !dir.Valid() || bodyBytes < 0 {
		return 0, transport.ErrInvalidArgument
	}
	var maxHeader int
	for _, l := range layouts {
		if l.dir == dir {
			maxHeader = max(maxHeader, l.fixed+l.extra+l.client)
		}
	}
	if !fitsFrame(maxHeader, bodyBytes) {
		return 0, transport.ErrMessageTooLarge
	}
	return maxHeader + bodyBytes, nil
}

func fitsFrame(header, body int) bool {
	return body <= math.MaxInt-header && uint64(header-4)+uint64(body) <= math.MaxUint32
}

func validSession(k Session) bool { return k == Conn || k == User }
func validEvent(e Event) bool     { return e == Connected || e == Reconnected || e == Disconnected }

// EncodeFrame 接管一份 Body，失败也归还。调用方交入已经校验或编码好的客户端包，
// 不重复解析。独占且预留足够时原地加头，共享或分段时仅追加独立头段。
func EncodeFrame(dir Direction, codec *packet.Codec, f Frame) (*buffer.Buffer, error) {
	size := f.Body.Len()
	n, err := f.headerBytes(dir, size, codec.BufferBytes())
	if err != nil {
		if f.Body != nil {
			f.Body.Release()
		}
		return nil, err
	}

	b, h := buffer.Prefix(n, f.Body)
	be := binary.BigEndian
	be.PutUint32(h, uint32(n+size-4))
	h[4], h[5] = byte(f.Cmd), 0
	if f.Disconnect {
		h[5] = 1
	}
	p := h[commonBytes:]
	switch f.Cmd {
	case Trigger, Uplink:
		if f.Cmd == Trigger {
			p[0] = byte(f.Event)
			p = p[1:]
		}
		be.PutUint64(p, uint64(f.CID))
		be.PutUint64(p[8:], uint64(f.UID))
	case Tell:
		be.PutUint64(p, uint64(f.Target))
		be.PutUint32(p[8:], uint32(f.Route))
		be.PutUint32(p[12:], uint32(f.Seq))
	case Push:
		p[0] = byte(f.Kind)
		be.PutUint64(p[1:], uint64(f.Target))
	case Multicast:
		p[0] = byte(f.Kind)
		be.PutUint16(p[1:], uint16(len(f.Targets)))
		for i, id := range f.Targets {
			be.PutUint64(p[3+8*i:], uint64(id))
		}
	case Broadcast:
		p[0] = byte(f.Kind)
	case Publish:
		p[0] = byte(len(f.Channel))
		copy(p[1:], f.Channel)
	}
	return b, nil
}

func (f *Frame) headerBytes(dir Direction, size, limit int) (int, error) {
	l := layouts[f.Cmd]
	if l.dir == 0 || dir != l.dir || (f.Disconnect && dir != NodeToGate) {
		return 0, transport.ErrInvalidArgument
	}
	n := l.fixed
	switch f.Cmd {
	case Trigger:
		if !validEvent(f.Event) || f.Body != nil {
			return 0, transport.ErrInvalidArgument
		}
	case Push, Broadcast, Multicast:
		if !validSession(f.Kind) {
			return 0, transport.ErrInvalidArgument
		}
		if f.Cmd == Multicast {
			if len(f.Targets) == 0 || len(f.Targets) > MaxTargets {
				return 0, transport.ErrInvalidArgument
			}
			n += len(f.Targets) * 8
		}
	case Publish:
		if len(f.Channel) == 0 || len(f.Channel) > MaxChannelBytes {
			return 0, transport.ErrInvalidArgument
		}
		n += len(f.Channel)
	}
	if size < l.client {
		return 0, transport.ErrInvalidArgument
	}
	if size-l.client > limit || !fitsFrame(n, size) {
		return 0, transport.ErrMessageTooLarge
	}
	return n, nil
}

// ReadFrame 先核对握手方向、命令和长度，再读目标字段及正文。上行与 Tell
// 按正文大小取池，避免固定头使正好 1 MiB 的正文占用 2 MiB。成功后接收方
// 对非 nil 的 Body 释放一次。失败不交出部分数据，本代连接不能再继续解析。
func ReadFrame(r *bufio.Reader, dir Direction, codec *packet.Codec) (Frame, error) {
	h, err := r.Peek(commonBytes)
	if err != nil {
		if len(h) > 0 {
			err = shortFrame(err)
		}
		return Frame{}, err
	}
	n := uint64(binary.BigEndian.Uint32(h)) + 4
	cmd, flags := Command(h[4]), h[5]
	l := layouts[cmd]
	if l.dir == 0 || dir != l.dir || flags > 1 || (flags != 0 && dir != NodeToGate) {
		return Frame{}, transport.ErrInvalidMessage
	}
	minSize := uint64(l.fixed + l.client)
	if n < minSize || (cmd == Trigger && n != minSize) {
		return Frame{}, transport.ErrInvalidMessage
	}
	limit := codec.BufferBytes()
	if n > math.MaxInt || n-minSize > uint64(limit)+uint64(l.extra) {
		return Frame{}, transport.ErrMessageTooLarge
	}

	f := Frame{Cmd: cmd, Disconnect: flags != 0}
	width := l.fixed
	if cmd == Uplink {
		width += l.client
	}
	extra, err := f.readFixed(r, codec, width, int(n))
	if err != nil {
		return Frame{}, err
	}
	if cmd == Trigger {
		return f, nil
	}
	if l.extra != 0 {
		if extra == 0 || n-minSize < uint64(extra) {
			return Frame{}, transport.ErrInvalidMessage
		}
		if int(n-minSize)-extra > limit {
			return Frame{}, transport.ErrMessageTooLarge
		}
		if err = f.readExtra(r, extra); err != nil {
			return Frame{}, err
		}
	}
	payload := int(n) - width - extra
	if dir == NodeToGate {
		// 下行保留完整客户端帧给 Gate。先借用 13 字节核对内外长度，再取池读整帧。
		header, err := r.Peek(l.client)
		if err != nil {
			return Frame{}, shortFrame(err)
		}
		f.Route, f.Seq, err = codec.ExtractHeader(header, payload)
		if err != nil {
			return Frame{}, err
		}
	}
	f.Body, err = readBlock(r, payload)
	if err != nil {
		return Frame{}, err
	}
	return f, nil
}

// 只在读缓冲放不下固定头时借用临时区。Peek 的切片必须在 Discard 前用完。
func (f *Frame) readFixed(r *bufio.Reader, codec *packet.Codec, width, size int) (int, error) {
	if width > r.Size() {
		b, err := readBlock(r, width)
		if err != nil {
			return 0, err
		}
		extra, err := f.fields(b.Bytes()[commonBytes:], codec, size)
		b.Release()
		return extra, err
	}
	h, err := r.Peek(width)
	if err != nil {
		return 0, shortFrame(err)
	}
	extra, err := f.fields(h[commonBytes:], codec, size)
	_, _ = r.Discard(width)
	return extra, err
}

func (f *Frame) fields(p []byte, codec *packet.Codec, size int) (int, error) {
	be := binary.BigEndian
	switch f.Cmd {
	case Trigger, Uplink:
		if f.Cmd == Trigger {
			f.Event, p = Event(p[0]), p[1:]
			if !validEvent(f.Event) {
				return 0, transport.ErrInvalidMessage
			}
		}
		f.CID, f.UID = int64(be.Uint64(p)), int64(be.Uint64(p[8:]))
		if f.Cmd == Uplink {
			var err error
			f.Route, f.Seq, err = codec.ExtractHeader(p[16:], size-layouts[Uplink].fixed)
			return 0, err
		}
	case Tell:
		f.Target = int64(be.Uint64(p))
		f.Route, f.Seq = int32(be.Uint32(p[8:])), int32(be.Uint32(p[12:]))
	case Push, Broadcast, Multicast:
		f.Kind = Session(p[0])
		if !validSession(f.Kind) {
			return 0, transport.ErrInvalidMessage
		}
		if f.Cmd == Push {
			f.Target = int64(be.Uint64(p[1:]))
		}
		if f.Cmd == Multicast {
			return 8 * int(be.Uint16(p[1:])), nil
		}
	case Publish:
		return int(p[0]), nil
	}
	return 0, nil
}

// 变长目标单独读取，避免下行队列持有已解析的整份目标列表。
func (f *Frame) readExtra(r *bufio.Reader, n int) error {
	b, err := readBlock(r, n)
	if err != nil {
		return err
	}
	p := b.Bytes()
	if f.Cmd == Multicast {
		f.Targets = make([]int64, n/8)
		for i := range f.Targets {
			f.Targets[i] = int64(binary.BigEndian.Uint64(p[i*8:]))
		}
	} else {
		f.Channel = string(p)
	}
	b.Release()
	return nil
}

var emptyBody = buffer.Static([]byte{})

func readBlock(r *bufio.Reader, n int) (*buffer.Buffer, error) {
	if n == 0 {
		return emptyBody, nil
	}
	b := buffer.Alloc(0, n)
	if b == nil {
		return nil, transport.ErrMessageTooLarge
	}
	if _, err := io.ReadFull(r, b.Bytes()); err != nil {
		b.Release()
		return nil, shortFrame(err)
	}
	return b, nil
}

func shortFrame(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
