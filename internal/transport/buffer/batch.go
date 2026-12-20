package buffer

import "net"

// Batch 由单个写者复用，接管本次取出的所有帧，直到写入返回才归还。
type Batch struct {
	parts net.Buffers
}

// 只顺带取出已就绪的帧。64 是本次上限，不等待凑批。
func (s *Batch) Write(conn net.Conn, first *Buffer, q <-chan *Buffer) error {
	var batch [64]*Buffer
	batch[0] = first
	n := 1
more:
	for n < len(batch) {
		select {
		case b := <-q:
			if b == nil {
				break more
			}
			batch[n] = b
			n++
		default:
			break more
		}
	}
	for _, b := range batch[:n] {
		b.VisitBytes(func(p []byte) bool { s.parts = append(s.parts, p); return true })
	}
	var err error
	if k, ok := conn.(interface{ WriteBuffers([][]byte) (int, error) }); ok {
		_, err = k.WriteBuffers(s.parts)
	} else {
		parts := s.parts
		_, err = parts.WriteTo(conn)
	}
	clear(s.parts)
	s.parts = s.parts[:0]
	for _, b := range batch[:n] {
		b.Release()
	}
	return err
}
