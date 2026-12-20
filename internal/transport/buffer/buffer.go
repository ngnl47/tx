// Package buffer 管理单个收发帧的连续存储和分段所有权。
// 来源为 Due core/buffer，许可见 tx/third_party/due/LICENSE。
package buffer

import (
	"math/bits"
	"sync"
	"sync/atomic"
)

// Buffer 持有首段和可选的只读后续帧。外层只持有后续帧的一份所有权，
// 不修改它的链接或读位置。构造、改写和移动视图只能由独占者执行。
type Buffer struct {
	block    []byte
	start    int
	headroom int
	tail     *Buffer

	pool   *sync.Pool
	owners atomic.Int32
	static bool
}

// 保留 Due 按 2 的幂分级的字节池。池只保存本级的连续存储。
var pools [33]sync.Pool

// Alloc 获取 size 个可写字节，留出 headroom 字节供后续逐层加头。
// 不支持的容量返回 nil。传输层应在分配前检查外部输入的长度。
func Alloc(headroom, size int) *Buffer {
	total := headroom + size
	if headroom < 0 || size < 0 || total < headroom || total == 0 {
		return nil
	}
	grade := bits.Len(uint(total - 1))
	if grade >= len(pools) || grade >= bits.UintSize-1 {
		return nil
	}
	pool := &pools[grade]
	b, _ := pool.Get().(*Buffer)
	if b == nil {
		b = &Buffer{block: make([]byte, 1<<grade), pool: pool}
	}
	b.block = b.block[:total]
	b.start = headroom
	b.headroom = headroom
	b.owners.Store(1)
	return b
}

// Wrap 借用已有切片，不复制。最后一个使用者释放之前，原持有者不得改写或复用切片。
func Wrap(data []byte) *Buffer {
	b := &Buffer{block: data[:len(data):len(data)]}
	b.owners.Store(1)
	return b
}

// Static 只用于永久只读的预制帧，每次发送完成均可调用 Release。
func Static(data []byte) *Buffer {
	return &Buffer{block: data, static: true}
}

// Share 在发布前将独占帧分给 n 个使用者，每人恰好释放一次。无接收者时直接 Release。
// 发布后只能读取，不能再分配份额或改变视图。
func (b *Buffer) Share(n int) {
	if n > 1 && !b.static {
		b.owners.Store(int32(n))
	}
}

// Release 归还一份所有权。最后一个使用者同时归还下层帧和本层存储。
// 调用后不能再访问 b 或它借出的切片。
func (b *Buffer) Release() {
	if b.static || b.owners.Add(-1) != 0 {
		return
	}
	if b.tail != nil {
		b.tail.Release()
		b.tail = nil
	}
	if b.pool != nil {
		b.pool.Put(b)
	}
}

// Prepend 只在独占且未移动的连续缓冲上使用预留区。失败不改变视图。
func (b *Buffer) Prepend(size int) []byte {
	if size < 0 || size > b.headroom || b.start != b.headroom || b.tail != nil || b.owners.Load() != 1 {
		return nil
	}
	b.start -= size
	b.headroom -= size
	return b.block[b.start : b.start+size : b.start+size]
}

// Prefix 接管 body 的一份所有权，返回完整帧及可写头部。空间不足或共享时
// 只增加一个头段。body 为 nil 时只分配头部。调用方须先验证长度。
func Prefix(size int, body *Buffer) (*Buffer, []byte) {
	if body != nil {
		if h := body.Prepend(size); h != nil {
			return body, h
		}
	}
	return Header(size, body)
}

// Header 将独立的头段放在正文前，接管一份正文所有权。size 必须为合法的正数。
func Header(size int, body *Buffer) (*Buffer, []byte) {
	b := Alloc(0, size)
	b.tail = body
	return b, b.block
}

// Resize 调整连续缓冲的可读长度，保留头部空间。用于原地编码或解密结束后确定实际长度。
func (b *Buffer) Resize(size int) bool {
	if size < 0 || b.tail != nil || size > cap(b.block)-b.start || b.owners.Load() != 1 {
		return false
	}
	b.block = b.block[:b.start+size]
	return true
}

// Slide 仅移动当前帧的读位置，不改写下层共享帧，也不把已消费的数据当成预留区。
func (b *Buffer) Slide(n int) bool {
	if n < 0 || n > b.Len() || b.owners.Load() != 1 {
		return false
	}
	b.start += n
	return true
}

// Len 返回视图内的总字节数。空正文允许传 nil。
func (b *Buffer) Len() int {
	n := 0
	for ; b != nil; b = b.tail {
		n += len(b.block) - b.start
	}
	return n
}

// VisitBytes 按发送顺序借出非空片段。回调返回 false 时立即停止。
func (b *Buffer) VisitBytes(visit func([]byte) bool) bool {
	skip := 0
	for ; b != nil; b = b.tail {
		skip += b.start
		if skip >= len(b.block) {
			skip -= len(b.block)
			continue
		}
		if !visit(b.block[skip:len(b.block):len(b.block)]) {
			return false
		}
		skip = 0
	}
	return true
}

// Bytes 返回完整内容。跨段时拼接，热路径写出优先用 VisitBytes。
func (b *Buffer) Bytes() []byte {
	if b.tail == nil {
		return b.block[b.start:len(b.block):len(b.block)]
	}
	return b.Slice(0, b.Len())
}

// Slice 只读提取 [lo,hi)。连续范围直接借用，跨段只复制所需范围。
func (b *Buffer) Slice(lo, hi int) []byte {
	if lo < 0 || lo >= hi || hi > b.Len() {
		return nil
	}
	var data []byte
	for ; b != nil; b = b.tail {
		lo += b.start
		hi += b.start
		if lo < len(b.block) {
			if data == nil {
				if hi <= len(b.block) {
					return b.block[lo:hi:hi]
				}
				data = make([]byte, 0, hi-lo)
			}
			data = append(data, b.block[lo:min(hi, len(b.block))]...)
			if hi <= len(b.block) {
				return data
			}
		}
		lo = max(0, lo-len(b.block))
		hi -= len(b.block)
	}
	return data
}

// Contiguous 判断 Bytes 是否能直接借用首段，供 WebSocket 选择单段写入。
func (b *Buffer) Contiguous() bool { return b.tail == nil }
