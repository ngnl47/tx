package packet

import (
	"bufio"
	"io"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// Read 返回一帧完整数据或握手，调用方持有一次释放责任。心跳只返回时间戳。
// 缓冲读取直接查看头部，普通读取使用池化临时区。解析完成后才消费缓冲头。
func (p *Codec) Read(r io.Reader) (FrameType, int64, *buffer.Buffer, error) {
	var head []byte
	var err error
	br, buffered := r.(*bufio.Reader)
	if buffered {
		head, err = br.Peek(prefixBytes)
	} else {
		tmp := buffer.Alloc(0, prefixBytes)
		defer tmp.Release()
		head = tmp.Bytes()
		_, err = io.ReadFull(r, head)
	}
	if err != nil {
		return FrameData, 0, nil, err
	}
	size := p.cfg.Order.Uint32(head)
	flag := head[sizeBytes]
	if flag&heartbeatBit != 0 {
		return p.readHeartbeat(r, br, size)
	}
	if size == 0 {
		return FrameData, 0, nil, transport.ErrInvalidMessage
	}
	if uint64(size) > uint64(p.cfg.BufferBytes)+uint64(p.header-sizeBytes) {
		return FrameData, 0, nil, transport.ErrMessageTooLarge
	}
	b := buffer.Alloc(ReadHeadroom, sizeBytes+int(size))
	if b == nil {
		return FrameData, 0, nil, transport.ErrMessageTooLarge
	}
	data := b.Bytes()
	copy(data, head)
	if buffered {
		_, _ = br.Discard(prefixBytes)
	}
	if _, err = io.ReadFull(r, data[prefixBytes:]); err != nil {
		b.Release()
		return FrameData, 0, nil, err
	}
	if flag&handshakeBit != 0 {
		return FrameHandshake, 0, b, nil
	}
	return FrameData, 0, b, nil
}

func (p *Codec) readHeartbeat(r io.Reader, br *bufio.Reader, size uint32) (FrameType, int64, *buffer.Buffer, error) {
	if size != 1 && size != 9 {
		return FrameData, 0, nil, transport.ErrInvalidMessage
	}
	var ts int64
	if br != nil {
		n := sizeBytes + int(size)
		data, err := br.Peek(n)
		if err != nil {
			return FrameData, 0, nil, err
		}
		if size == 9 {
			ts = int64(p.cfg.Order.Uint64(data[prefixBytes:]))
		}
		_, _ = br.Discard(n)
	} else if size == 9 {
		var stamp [8]byte
		if _, err := io.ReadFull(r, stamp[:]); err != nil {
			return FrameData, 0, nil, err
		}
		ts = int64(p.cfg.Order.Uint64(stamp[:]))
	}
	return FrameHeartbeat, ts, nil, nil
}
