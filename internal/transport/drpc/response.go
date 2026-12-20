package drpc

import (
	"encoding/binary"
	"errors"
	"net/netip"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// Code 表示传输命令的执行结果，不代表业务执行或客户端确认。
type Code uint16

const (
	OK              Code = 0
	NotFoundSession Code = 1
	InternalError   Code = 2
)

// ResultCode 保留旧协议可区分的会话缺失错误。
func ResultCode(err error) Code {
	switch {
	case err == nil:
		return OK
	case errors.Is(err, transport.ErrNotFoundSession):
		return NotFoundSession
	default:
		return InternalError
	}
}

// Err 将远端结果映射到本地错误。未识别的结果不可解释为成功。
func (c Code) Err() error {
	switch c {
	case OK:
		return nil
	case NotFoundSession:
		return transport.ErrNotFoundSession
	default:
		return transport.ErrUnknownError
	}
}

func response(cmd Command, seq uint64, code Code, size int) (*buffer.Buffer, []byte) {
	b, h := encode(cmd, seq, 2+size, nil)
	binary.BigEndian.PutUint16(h, uint16(code))
	return b, h[2:]
}

// EncodeStatus 供只返回状态码的命令使用。
func EncodeStatus(cmd Command, seq uint64, code Code) *buffer.Buffer {
	b, _ := response(cmd, seq, code, 0)
	return b
}

// DecodeStatus 只接受两个字节的状态码。
func DecodeStatus(data []byte) (Code, error) {
	if len(data) != 2 {
		return 0, transport.ErrInvalidMessage
	}
	return Code(binary.BigEndian.Uint16(data)), nil
}

// EncodeCount 供 Stat、Multicast、Broadcast、Publish 使用。失败或数量为零时省略计数。
func EncodeCount(cmd Command, seq uint64, code Code, count uint64) *buffer.Buffer {
	if code != OK || count == 0 {
		return EncodeStatus(cmd, seq, code)
	}
	b, h := response(cmd, seq, code, 8)
	binary.BigEndian.PutUint64(h, count)
	return b
}

// DecodeCount 仅在成功且携带数量时返回非零值。
func DecodeCount(data []byte) (Code, uint64, error) {
	if len(data) != 2 && len(data) != 10 {
		return 0, 0, transport.ErrInvalidMessage
	}
	code := Code(binary.BigEndian.Uint16(data))
	if code == OK && len(data) == 10 {
		return code, binary.BigEndian.Uint64(data[2:]), nil
	}
	return code, 0, nil
}

// EncodeOnline 即便返回失败状态也保留在线标志字节。
func EncodeOnline(seq uint64, code Code, online bool) *buffer.Buffer {
	b, h := response(IsOnline, seq, code, 1)
	h[0] = boolByte(online)
	return b
}

// DecodeOnline 读取在线状态响应。
func DecodeOnline(data []byte) (Code, bool, error) {
	if len(data) != 3 {
		return 0, false, transport.ErrInvalidMessage
	}
	return Code(binary.BigEndian.Uint16(data)), data[2] == 1, nil
}

// EncodeState 编码节点状态查询响应。
func EncodeState(seq uint64, code Code, state State) *buffer.Buffer {
	b, h := response(GetState, seq, code, 1)
	h[0] = byte(state)
	return b
}

// DecodeState 读取节点状态查询响应。
func DecodeState(data []byte) (Code, State, error) {
	if len(data) != 3 {
		return 0, 0, transport.ErrInvalidMessage
	}
	return Code(binary.BigEndian.Uint16(data)), State(data[2]), nil
}

// EncodeIP 省略失败或无效地址，映射的 IPv4 使用四字节编码。
func EncodeIP(seq uint64, code Code, ip string) *buffer.Buffer {
	if code != OK || ip == "" {
		return EncodeStatus(GetIP, seq, code)
	}
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return EncodeStatus(GetIP, seq, code)
	}
	addr = addr.Unmap()
	b, h := response(GetIP, seq, code, addr.BitLen()/8)
	copy(h, addr.AsSlice())
	return b
}

// DecodeIP 接受空地址、IPv4 和 IPv6。
func DecodeIP(data []byte) (Code, string, error) {
	if len(data) != 2 && len(data) != 6 && len(data) != 18 {
		return 0, "", transport.ErrInvalidMessage
	}
	code := Code(binary.BigEndian.Uint16(data))
	if code != OK || len(data) == 2 {
		return code, "", nil
	}
	addr, _ := netip.AddrFromSlice(data[2:])
	return code, addr.Unmap().String(), nil
}
