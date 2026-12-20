package drpc

import (
	"encoding/binary"
	"math"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

// 上行和单播各自需要的完整传输头大小。
const (
	DeliverHeadroom = headerSize + 16
	PushHeadroom    = headerSize + 10
)

func putIDs(h []byte, cid, uid int64) {
	binary.BigEndian.PutUint64(h, uint64(cid))
	binary.BigEndian.PutUint64(h[8:], uint64(uid))
}

func readIDs(h []byte) (int64, int64) {
	return int64(binary.BigEndian.Uint64(h)), int64(binary.BigEndian.Uint64(h[8:]))
}

func putTarget(h []byte, kind Session, id int64) {
	h[0] = byte(kind)
	binary.BigEndian.PutUint64(h[1:], uint64(id))
}

func readTarget(h []byte) (Session, int64) {
	return Session(h[0]), int64(binary.BigEndian.Uint64(h[1:]))
}

// EncodeDeliver 接管上行或内部投递帧。内部投递允许 CID、UID 为零。
func EncodeDeliver(seq uint64, cid, uid int64, body *buffer.Buffer) *buffer.Buffer {
	b, h := encode(Deliver, seq, 16, body)
	putIDs(h, cid, uid)
	return b
}

// DecodeDeliver 成功时将接收帧滑到原消息，失败时仍由接收方持有未移动的帧。
func DecodeDeliver(body *buffer.Buffer) (int64, int64, error) {
	data := body.Slice(0, 16)
	if data == nil || !body.Slide(16) {
		return 0, 0, transport.ErrInvalidMessage
	}
	cid, uid := readIDs(data)
	return cid, uid, nil
}

// EncodePush 接管一份下行单播正文。
func EncodePush(seq uint64, kind Session, target int64, disconnect bool, body *buffer.Buffer) *buffer.Buffer {
	b, h := encode(Push, seq, 10, body)
	putTarget(h, kind, target)
	h[9] = boolByte(disconnect)
	return b
}

// DecodePush 读取目标和推送后断开标志，成功时剩余部分是原消息。
func DecodePush(body *buffer.Buffer) (Session, int64, bool, error) {
	data := body.Slice(0, 10)
	if data == nil || !body.Slide(10) {
		return 0, 0, false, transport.ErrInvalidMessage
	}
	kind, id := readTarget(data)
	return kind, id, data[9] == 1, nil
}

// EncodeBroadcast 接管一份广播正文。
func EncodeBroadcast(seq uint64, kind Session, disconnect bool, body *buffer.Buffer) *buffer.Buffer {
	b, h := encode(Broadcast, seq, 2, body)
	h[0] = byte(kind)
	h[1] = boolByte(disconnect)
	return b
}

// DecodeBroadcast 读取广播范围，将帧滑到正文。
func DecodeBroadcast(body *buffer.Buffer) (Session, bool, error) {
	data := body.Slice(0, 2)
	if data == nil || !body.Slide(2) {
		return 0, false, transport.ErrInvalidMessage
	}
	return Session(data[0]), data[1] == 1, nil
}

// EncodePublish 频道按字节计长。失败时不接管正文。
func EncodePublish(seq uint64, channel string, disconnect bool, body *buffer.Buffer) (*buffer.Buffer, error) {
	if len(channel) > math.MaxUint8 {
		return nil, transport.ErrInvalidArgument
	}
	b, h := encode(Publish, seq, 2+len(channel), body)
	h[0] = byte(len(channel))
	copy(h[1:], channel)
	h[len(h)-1] = boolByte(disconnect)
	return b, nil
}

// DecodePublish 校验频道及断开标志均在帧内，再移动读位置。
func DecodePublish(body *buffer.Buffer) (string, bool, error) {
	data := body.Bytes()
	if len(data) < 2 {
		return "", false, transport.ErrInvalidMessage
	}
	n := int(data[0])
	if !body.Slide(2 + n) {
		return "", false, transport.ErrInvalidMessage
	}
	return string(data[1 : 1+n]), data[1+n] == 1, nil
}

// EncodeMulticast 目标数使用无符号 16 位。失败时不接管正文。
func EncodeMulticast(seq uint64, kind Session, targets []int64, disconnect bool, body *buffer.Buffer) (*buffer.Buffer, error) {
	if len(targets) > math.MaxUint16 {
		return nil, transport.ErrInvalidArgument
	}
	b, h := encode(Multicast, seq, 4+8*len(targets), body)
	putTargets(h, kind, targets)
	h[len(h)-1] = boolByte(disconnect)
	return b, nil
}

// DecodeMulticast 读取组播目标并保留分发所需的原消息。
func DecodeMulticast(body *buffer.Buffer) (Session, []int64, bool, error) {
	data := body.Bytes()
	kind, ids, end, err := readTargets(data, 1)
	if err != nil || !body.Slide(end+1) {
		return 0, nil, false, transport.ErrInvalidMessage
	}
	return kind, ids, data[end] == 1, nil
}

// EncodeSubscription 编码 Subscribe 或 Unsubscribe。频道使用目标列表后的全部字节。
func EncodeSubscription(cmd Command, seq uint64, kind Session, targets []int64, channel string) (*buffer.Buffer, error) {
	if len(targets) > math.MaxUint16 || len(channel) > math.MaxUint8 {
		return nil, transport.ErrInvalidArgument
	}
	b, h := encode(cmd, seq, 3+8*len(targets)+len(channel), nil)
	putTargets(h, kind, targets)
	copy(h[3+8*len(targets):], channel)
	return b, nil
}

// DecodeSubscription 返回独立持有的目标和频道。
func DecodeSubscription(data []byte) (Session, []int64, string, error) {
	kind, ids, end, err := readTargets(data, 0)
	if err != nil {
		return 0, nil, "", err
	}
	return kind, ids, string(data[end:]), nil
}

func putTargets(h []byte, kind Session, ids []int64) {
	h[0] = byte(kind)
	binary.BigEndian.PutUint16(h[1:], uint16(len(ids)))
	for i, id := range ids {
		binary.BigEndian.PutUint64(h[3+i*8:], uint64(id))
	}
}

// 先校验整个列表及必需的尾部字段，再按声明数量分配。
func readTargets(data []byte, trailer int) (Session, []int64, int, error) {
	if len(data) < 3 {
		return 0, nil, 0, transport.ErrInvalidMessage
	}
	n := int(binary.BigEndian.Uint16(data[1:]))
	end := 3 + 8*n
	if end+trailer > len(data) {
		return 0, nil, 0, transport.ErrInvalidMessage
	}
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(binary.BigEndian.Uint64(data[3+i*8:]))
	}
	return Session(data[0]), ids, end, nil
}
