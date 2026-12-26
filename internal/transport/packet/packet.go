// Package packet 处理客户端数据、握手和心跳帧。正文由调用方编码。
// 来源为 Due packet，许可见 tx/third_party/due/LICENSE。
package packet

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

const (
	sizeBytes        = 4
	prefixBytes      = sizeBytes + 1
	handshakeBit     = 1
	heartbeatBit     = 1 << 7
	clientFieldBytes = 4
	// ClientHeaderBytes 是 NewClientCodec 的业务帧头长度，包含四字节长度本身。
	ClientHeaderBytes = prefixBytes + 2*clientFieldBytes
	// ReadHeadroom 供上行传输追加外层包头，不能算入客户端包长。
	ReadHeadroom = 32
)

// FrameType 标识接入帧类型。心跳优先于握手标记。
type FrameType uint8

const (
	FrameData FrameType = iota
	FrameHeartbeat
	FrameHandshake
)

// Config 由装配方按接入协议提供。SeqBytes 为零时不传请求序号。
type Config struct {
	Order         binary.ByteOrder
	RouteBytes    int
	SeqBytes      int
	BufferBytes   int
	HeartbeatTime bool
}

// Codec 按连接使用的协议构造，创建后可并发复用。
type Codec struct {
	cfg       Config
	header    int
	heartbeat *buffer.Buffer
}

// NewClientCodec 固定客户端协议的四字节大端 Route 与 Seq，正文上限归各自的运行实例。
func NewClientCodec(bufferBytes int) (*Codec, error) {
	return New(Config{Order: binary.BigEndian, RouteBytes: clientFieldBytes, SeqBytes: clientFieldBytes, BufferBytes: bufferBytes})
}

// BufferBytes 返回本实例的业务正文上限，不含客户端帧头。
func (p *Codec) BufferBytes() int { return p.cfg.BufferBytes }

// New 校验完整参数，错误交给装配方处理。这里不读取全局配置。
func New(cfg Config) (*Codec, error) {
	valid := func(n int) bool { return n == 1 || n == 2 || n == 4 }
	if cfg.Order == nil || !valid(cfg.RouteBytes) || (cfg.SeqBytes != 0 && !valid(cfg.SeqBytes)) || cfg.BufferBytes < 0 {
		return nil, fmt.Errorf("packet: invalid config %+v", cfg)
	}
	header := prefixBytes + cfg.RouteBytes + cfg.SeqBytes
	if uint64(cfg.BufferBytes) > math.MaxUint32-uint64(header-sizeBytes) {
		return nil, transport.ErrMessageTooLarge
	}
	hb := make([]byte, prefixBytes)
	cfg.Order.PutUint32(hb, 1)
	hb[sizeBytes] = heartbeatBit
	return &Codec{cfg: cfg, header: header, heartbeat: buffer.Static(hb)}, nil
}

// MessageHeadroom 为池化编码预留按 16 字节对齐的包头空间。
func (p *Codec) MessageHeadroom() int { return (p.header + 15) &^ 15 }

// PackMessage 接管正文的一份所有权。失败时正文仍归调用方，视图不变。
// 未启用请求序号时忽略 seq。nil 正文表示空消息。
func (p *Codec) PackMessage(route, seq int32, body *buffer.Buffer) (*buffer.Buffer, error) {
	if !fits(route, p.cfg.RouteBytes) {
		return nil, transport.ErrRouteOverflow
	}
	if p.cfg.SeqBytes != 0 && !fits(seq, p.cfg.SeqBytes) {
		return nil, transport.ErrSeqOverflow
	}
	size := body.Len()
	if size > p.cfg.BufferBytes {
		return nil, transport.ErrMessageTooLarge
	}
	frame, h := buffer.Prefix(p.header, body)
	p.cfg.Order.PutUint32(h, uint32(p.header-sizeBytes+size))
	h[sizeBytes] = 0
	off := prefixBytes + p.cfg.RouteBytes
	p.put(h[prefixBytes:off], route)
	p.put(h[off:], seq)
	return frame, nil
}

func fits(v int32, width int) bool {
	maxValue := int32(1<<(8*width-1) - 1)
	return v >= ^maxValue && v <= maxValue
}

func (p *Codec) put(dst []byte, v int32) {
	switch len(dst) {
	case 1:
		dst[0] = byte(v)
	case 2:
		p.cfg.Order.PutUint16(dst, uint16(v))
	case 4:
		p.cfg.Order.PutUint32(dst, uint32(v))
	}
}

func (p *Codec) get(src []byte) int32 {
	switch len(src) {
	case 1:
		return int32(int8(src[0]))
	case 2:
		return int32(int16(p.cfg.Order.Uint16(src)))
	case 4:
		return int32(p.cfg.Order.Uint32(src))
	}
	return 0
}

// ExtractRouteSeq 仅检查并读取头部，分段正文无需拼接。
func (p *Codec) ExtractRouteSeq(frame *buffer.Buffer) (int32, int32, error) {
	return p.ExtractHeader(frame.Slice(0, p.header), frame.Len())
}

// ExtractHeader 只借用业务帧头，供接收方在读取正文前核对内外长度。
// frameBytes 是包含帧头的完整客户端帧长度。
func (p *Codec) ExtractHeader(h []byte, frameBytes int) (int32, int32, error) {
	if len(h) < p.header || frameBytes < p.header || h[sizeBytes]&(handshakeBit|heartbeatBit) != 0 || uint64(p.cfg.Order.Uint32(h)) != uint64(frameBytes-sizeBytes) {
		return 0, 0, transport.ErrInvalidMessage
	}
	off := prefixBytes + p.cfg.RouteBytes
	return p.get(h[prefixBytes:off]), p.get(h[off:p.header]), nil
}

// ExtractMessage 只读借用正文，适用于共享帧。帧释放或移动后借用结束。
func (p *Codec) ExtractMessage(frame *buffer.Buffer) (int32, int32, []byte, error) {
	route, seq, err := p.ExtractRouteSeq(frame)
	if err != nil {
		return 0, 0, nil, err
	}
	return route, seq, frame.Slice(p.header, frame.Len()), nil
}

// UnpackMessage 在独占帧上移除包头。成功后原帧即为正文，仍由调用方释放。
func (p *Codec) UnpackMessage(frame *buffer.Buffer) (int32, int32, error) {
	route, seq, err := p.ExtractRouteSeq(frame)
	if err != nil || !frame.Slide(p.header) {
		return 0, 0, transport.ErrInvalidMessage
	}
	return route, seq, nil
}

// PackHandshake 借用握手正文直到发送完成。握手不占用业务路由号。
func (p *Codec) PackHandshake(data []byte) (*buffer.Buffer, error) {
	if len(data) > p.cfg.BufferBytes {
		return nil, transport.ErrMessageTooLarge
	}
	frame, h := buffer.Prefix(prefixBytes, buffer.Wrap(data))
	p.cfg.Order.PutUint32(h, uint32(len(data)+1))
	h[sizeBytes] = handshakeBit
	return frame, nil
}

// ExtractHandshake 借用握手正文，不改变帧。
func (p *Codec) ExtractHandshake(frame *buffer.Buffer) ([]byte, error) {
	h := frame.Slice(0, prefixBytes)
	if h == nil || h[sizeBytes]&handshakeBit == 0 || uint64(p.cfg.Order.Uint32(h)) != uint64(frame.Len()-sizeBytes) {
		return nil, transport.ErrInvalidMessage
	}
	return frame.Slice(prefixBytes, frame.Len()), nil
}

// PackHeartbeat 仅服务端按配置带纳秒时间戳。共享的无时间戳心跳可安全释放。
func (p *Codec) PackHeartbeat(server bool) *buffer.Buffer {
	if !server || !p.cfg.HeartbeatTime {
		return p.heartbeat
	}
	b := buffer.Alloc(0, prefixBytes+8)
	data := b.Bytes()
	p.cfg.Order.PutUint32(data, 9)
	data[sizeBytes] = heartbeatBit
	p.cfg.Order.PutUint64(data[prefixBytes:], uint64(time.Now().UnixNano()))
	return b
}
