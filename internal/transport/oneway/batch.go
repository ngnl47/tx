package oneway

import (
	"context"
	"io"
	"net"

	"github.com/ngnl47/tx/internal/transport/buffer"
)

const maxBatchBytes = 4 << 20

// batch 由连接代的唯一写者持有。出队不退还额度，跨批预取的帧也在本代计费。
type batch struct {
	frames [64]*buffer.Buffer
	count  int
	size   int
	carry  *buffer.Buffer
	parts  net.Buffers
}

// take 只等首帧，随后取走当前可读的连续前缀。合法大帧可独占一批。
// 返回 false 时已取出的帧仍归写者，随本代一起丢弃。
func (b *batch) take(ctx context.Context, queue <-chan *buffer.Buffer) bool {
	if ctx.Err() != nil {
		return false
	}
	if b.carry != nil {
		b.frames[0], b.carry = b.carry, nil
	} else {
		select {
		case <-ctx.Done():
			return false
		case b.frames[0] = <-queue:
		}
	}
	b.count, b.size = 1, b.frames[0].Len()
more:
	for b.count < len(b.frames) && b.size < maxBatchBytes {
		select {
		case next := <-queue:
			n := next.Len()
			if n > maxBatchBytes-b.size {
				b.carry = next
				break more
			}
			b.frames[b.count] = next
			b.count++
			b.size += n
		default:
			break more
		}
	}
	return ctx.Err() == nil
}

// writeTo 借用全部分段直至写操作返回。部分写失败时由调用方退役本代，整批不重投。
func (b *batch) writeTo(w io.Writer) error {
	for _, f := range b.frames[:b.count] {
		f.VisitBytes(func(p []byte) bool {
			b.parts = append(b.parts, p)
			return true
		})
	}
	// WriteTo 会推进切片并修改元素。保留原始范围以清除残留引用并复用写向量。
	all := b.parts
	n, err := b.parts.WriteTo(w)
	clear(all)
	b.parts = all[:0]
	if err == nil && n != int64(b.size) {
		return io.ErrShortWrite
	}
	return err
}

// release 在写完成后归还本批缓冲并返回应结清的额度，保留下一批首帧。
func (b *batch) release() (frames, bytes int) {
	frames, bytes = b.count, b.size
	for _, f := range b.frames[:frames] {
		f.Release()
	}
	clear(b.frames[:frames])
	b.count, b.size = 0, 0
	return frames, bytes
}

// discard 仅在封闭本代准入且写操作结束后调用。队列无后续写入，也不关闭。
func (b *batch) discard(queue <-chan *buffer.Buffer) (frames, bytes int) {
	frames, bytes = b.release()
	if b.carry != nil {
		frames++
		bytes += b.carry.Len()
		b.carry.Release()
		b.carry = nil
	}
	for len(queue) > 0 {
		f := <-queue
		frames++
		bytes += f.Len()
		f.Release()
	}
	return frames, bytes
}
