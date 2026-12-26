package oneway

import (
	"context"
	"sync"

	"github.com/ngnl47/tx/internal/transport/buffer"
)

// generation 从首次接纳开始独占一条队列。拨号或写入失败即告终，不跨代转交。
type generation struct {
	target *Target
	slot   *slot
	ctx    context.Context
	cancel context.CancelFunc
	queue  chan *buffer.Buffer
}

func newGeneration(t *Target, slot *slot) *generation {
	ctx, cancel := context.WithCancel(context.Background())
	return &generation{
		target: t, slot: slot, ctx: ctx, cancel: cancel,
		queue: make(chan *buffer.Buffer, t.sender.budget.FramesPerSlot),
	}
}

// stop 只撤销自己的准入，避免迟到的读写错误误关后续连接。
func (g *generation) stop() {
	g.slot.mu.Lock()
	if g.slot.active == g {
		g.slot.active = nil
		g.cancel()
	}
	g.slot.mu.Unlock()
}

func (g *generation) settle(frames, bytes int) {
	g.slot.mu.Lock()
	g.slot.frames -= frames
	g.slot.bytes -= bytes
	g.slot.mu.Unlock()
}

func (g *generation) run() {
	t := g.target
	s := t.sender
	var b batch
	var unknown int
	var network sync.WaitGroup

	// 拨号与握手共用期限。先登记关闭动作，保证握手、慢写和空闲读均可被退役中断。
	ctx, cancel := context.WithTimeout(g.ctx, handshakeLimit)
	c, err := s.dial(ctx, "tcp", t.address)
	if err == nil {
		network.Add(1)
		context.AfterFunc(g.ctx, func() {
			defer network.Done()
			_ = c.Close()
		})
		err = ClientHandshake(ctx, c, s.dir, s.source, t.id)
	}
	cancel()
	if err == nil {
		// 握手后只等一次断开。反向数据违反单向协议，也结束本代。
		network.Go(func() {
			var one [1]byte
			_, _ = c.Read(one[:])
			g.stop()
		})
		for b.take(g.ctx, g.queue) {
			if b.writeTo(c) != nil {
				// 一次向量写可能覆盖多个帧。整批均不声称远端已接纳或必然未收。
				unknown = b.count
				break
			}
			g.settle(b.release())
		}
	}

	g.stop()
	network.Wait()
	discarded, size := b.discard(g.queue)
	g.settle(discarded, size)
	if t.retired.Load() {
		s.mu.Lock()
		s.forgetIdle(t.id)
		s.mu.Unlock()
	}
	if report := s.OnFailure; report != nil {
		for range unknown {
			report("send_unknown")
		}
		// 预取帧和排队帧从未交给网络，与结果未知的批次分开统计。
		for range discarded - unknown {
			report("send_discarded")
		}
	}
}
