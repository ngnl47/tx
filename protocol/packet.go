package protocol

import (
	"math"

	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// 完整帧已有内存边界。仅复用固定的包头格式，不从这里读取网络或决定接入包长。
var wire, _ = packet.NewClientCodec(math.MaxInt32)

// PackMessage 生成独立的客户端数据帧，方便已有消息传输的工具接入。
func PackMessage(route, seq int32, body []byte) ([]byte, error) {
	b := buffer.Wrap(body)
	frame, err := wire.PackMessage(route, seq, b)
	if err != nil {
		b.Release()
		return nil, err
	}
	defer frame.Release()
	out := make([]byte, 0, frame.Len())
	frame.VisitBytes(func(part []byte) bool {
		out = append(out, part...)
		return true
	})
	return out, nil
}

// ExtractMessage 读取单个完整帧，校验声明长度。正文借用原切片，供回放及工具解码。
func ExtractMessage(frame []byte) (route, seq int32, body []byte, err error) {
	return wire.ExtractMessage(buffer.Static(frame))
}
