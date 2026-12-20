package network

import (
	"bufio"
	"io"
	"net"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/kcp-go/v5"

	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// write 接管首帧和本轮实际取出的其他帧，无论写入成败均须归还。
type socket interface {
	io.Closer
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetWriteDeadline(time.Time) error
	read(*packet.Codec) (packet.FrameType, int64, *buffer.Buffer, error)
	write(*buffer.Buffer, <-chan *buffer.Buffer) error
}

type wsSocket struct{ *websocket.Conn }

func (s wsSocket) read(p *packet.Codec) (packet.FrameType, int64, *buffer.Buffer, error) {
	for {
		mt, r, err := s.NextReader()
		if err != nil {
			return 0, 0, nil, err
		}
		if mt == websocket.BinaryMessage {
			return p.Read(r)
		}
	}
}

// WS 的一个二进制消息承载一个完整客户端帧，分段正文不展平。
func (s wsSocket) write(b *buffer.Buffer, _ <-chan *buffer.Buffer) error {
	defer b.Release()
	if b.Contiguous() {
		return s.WriteMessage(websocket.BinaryMessage, b.Bytes())
	}
	w, err := s.NextWriter(websocket.BinaryMessage)
	if err != nil {
		return err
	}
	b.VisitBytes(func(part []byte) bool {
		var n int
		n, err = w.Write(part)
		if err == nil && n != len(part) {
			err = io.ErrShortWrite
		}
		return err == nil
	})
	if closeErr := w.Close(); err == nil {
		err = closeErr
	}
	return err
}

type streamSocket struct {
	net.Conn
	reader io.Reader
	batch  buffer.Batch
}

func stream(conn net.Conn) *streamSocket {
	var reader io.Reader
	if s, ok := conn.(*kcp.UDPSession); ok {
		// 与原 KCP 客户端、服务端的有效参数一致。
		s.SetMtu(1400)
		s.SetNoDelay(1, 10, 2, 1)
		s.SetWriteDelay(true)
		s.SetWindowSize(32, 32)
		reader = s
	} else {
		reader = bufio.NewReader(conn)
	}
	return &streamSocket{Conn: conn, reader: reader}
}

func (s *streamSocket) read(p *packet.Codec) (packet.FrameType, int64, *buffer.Buffer, error) {
	return p.Read(s.reader)
}

func (s *streamSocket) write(first *buffer.Buffer, q <-chan *buffer.Buffer) error {
	return s.batch.Write(s.Conn, first, q)
}
