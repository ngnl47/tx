package packet

import "github.com/ngnl47/tx/internal/transport/buffer"

// Message 的 Data 是编码方交出的只读正文。发送返回后仍可能在途，调用者不得复用底层数组。
type Message struct {
	Route, Seq int32
	Data       []byte
}

// Pack 将编码方交出的只读正文封装为 Gate 下行的客户端业务帧。
func (m Message) Pack(codec *Codec) (*buffer.Buffer, error) {
	var data *buffer.Buffer
	if len(m.Data) > 0 {
		data = buffer.Wrap(m.Data)
	}
	b, err := codec.PackMessage(m.Route, m.Seq, data)
	if err != nil && data != nil {
		data.Release()
	}
	return b, err
}
