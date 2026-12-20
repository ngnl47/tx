package drpc

import (
	"encoding/binary"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// 下列类型只表示线上的单字节字段。服务实例、会话及事件处理归集群运行时。
type (
	Kind    byte
	Session byte
	Event   byte
	State   byte
)

const (
	Gate   Kind = 1
	Node   Kind = 2
	Mesh   Kind = 3
	Master Kind = 4

	Conn Session = 1
	User Session = 2

	Connected    Event = 1
	Reconnected  Event = 2
	Disconnected Event = 3

	Shut State = 0
	Work State = 1
	Busy State = 2
	Hang State = 3
)

// String 沿用 Gate、Node 和 Mesh 在服务发现中的状态名。
func (s State) String() string {
	switch s {
	case Work:
		return "work"
	case Busy:
		return "busy"
	case Hang:
		return "hang"
	default:
		return "shut"
	}
}

// EncodeHandshake 编码实例类别、实例 ID 和连接代次。
func EncodeHandshake(seq uint64, kind Kind, id string, epoch uint64) *buffer.Buffer {
	b, h := encode(Handshake, seq, 1+len(id)+8, nil)
	h[0] = byte(kind)
	copy(h[1:], id)
	binary.BigEndian.PutUint64(h[1+len(id):], epoch)
	return b
}

// DecodeHandshake 要求实例 ID 非空。
func DecodeHandshake(data []byte) (Kind, string, uint64, error) {
	if len(data) < 10 {
		return 0, "", 0, transport.ErrInvalidMessage
	}
	end := len(data) - 8
	return Kind(data[0]), string(data[1:end]), binary.BigEndian.Uint64(data[end:]), nil
}

// EncodeBind 绑定物理连接与用户。
func EncodeBind(seq uint64, cid, uid int64) *buffer.Buffer {
	b, h := encode(Bind, seq, 16, nil)
	putIDs(h, cid, uid)
	return b
}

// DecodeBind 读取绑定的 CID、UID。
func DecodeBind(data []byte) (int64, int64, error) {
	if len(data) != 16 {
		return 0, 0, transport.ErrInvalidMessage
	}
	cid, uid := readIDs(data)
	return cid, uid, nil
}

// EncodeUnbind 编码待解绑的 UID。
func EncodeUnbind(seq uint64, uid int64) *buffer.Buffer {
	b, h := encode(Unbind, seq, 8, nil)
	binary.BigEndian.PutUint64(h, uint64(uid))
	return b
}

// DecodeUnbind 读取待解绑的 UID。
func DecodeUnbind(data []byte) (int64, error) {
	if len(data) != 8 {
		return 0, transport.ErrInvalidMessage
	}
	return int64(binary.BigEndian.Uint64(data)), nil
}

// EncodeTarget 用于 GetIP 和 IsOnline 的会话目标。
func EncodeTarget(cmd Command, seq uint64, kind Session, id int64) *buffer.Buffer {
	b, h := encode(cmd, seq, 9, nil)
	putTarget(h, kind, id)
	return b
}

// DecodeTarget 读取 GetIP 和 IsOnline 的会话目标。
func DecodeTarget(data []byte) (Session, int64, error) {
	if len(data) != 9 {
		return 0, 0, transport.ErrInvalidMessage
	}
	kind, id := readTarget(data)
	return kind, id, nil
}

// EncodeDisconnect 生成断开请求。force 是原协议的强制断开标志。
func EncodeDisconnect(seq uint64, kind Session, id int64, force bool) *buffer.Buffer {
	b, h := encode(Disconnect, seq, 10, nil)
	putTarget(h, kind, id)
	h[9] = boolByte(force)
	return b
}

// DecodeDisconnect 读取断开目标与标志。
func DecodeDisconnect(data []byte) (Session, int64, bool, error) {
	if len(data) != 10 {
		return 0, 0, false, transport.ErrInvalidMessage
	}
	kind, id := readTarget(data)
	return kind, id, data[9] == 1, nil
}

// EncodeTrigger 仅在有 UID 时附加用户身份。
func EncodeTrigger(seq uint64, event Event, cid, uid int64) *buffer.Buffer {
	n := 9
	if uid != 0 {
		n += 8
	}
	b, h := encode(Trigger, seq, n, nil)
	h[0] = byte(event)
	binary.BigEndian.PutUint64(h[1:], uint64(cid))
	if uid != 0 {
		binary.BigEndian.PutUint64(h[9:], uint64(uid))
	}
	return b
}

// DecodeTrigger 同时支持仅有 CID 和已经绑定 UID 的事件。
func DecodeTrigger(data []byte) (Event, int64, int64, error) {
	if len(data) != 9 && len(data) != 17 {
		return 0, 0, 0, transport.ErrInvalidMessage
	}
	var uid int64
	if len(data) == 17 {
		uid = int64(binary.BigEndian.Uint64(data[9:]))
	}
	return Event(data[0]), int64(binary.BigEndian.Uint64(data[1:])), uid, nil
}

// EncodeStat 选择按连接或用户统计。
func EncodeStat(seq uint64, kind Session) *buffer.Buffer {
	b, h := encode(Stat, seq, 1, nil)
	h[0] = byte(kind)
	return b
}

// DecodeStat 读取统计范围。
func DecodeStat(data []byte) (Session, error) {
	if len(data) != 1 {
		return 0, transport.ErrInvalidMessage
	}
	return Session(data[0]), nil
}

// EncodeGetState 生成无参数的状态查询。
func EncodeGetState(seq uint64) *buffer.Buffer {
	b, _ := encode(GetState, seq, 0, nil)
	return b
}

// DecodeGetState 要求私有部分为空。
func DecodeGetState(data []byte) error {
	if len(data) != 0 {
		return transport.ErrInvalidMessage
	}
	return nil
}

// EncodeSetState 生成状态变更请求。
func EncodeSetState(seq uint64, state State) *buffer.Buffer {
	b, h := encode(SetState, seq, 1, nil)
	h[0] = byte(state)
	return b
}

// DecodeSetState 读取目标状态，状态转换由接收方决定。
func DecodeSetState(data []byte) (State, error) {
	if len(data) != 1 {
		return 0, transport.ErrInvalidMessage
	}
	return State(data[0]), nil
}
