package drpc

import (
	"bufio"
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
)

const heartbeatInterval = 10 * time.Second

var (
	ErrWriteTimeout = errors.New("drpc: write queue timeout")
	ErrDisconnected = errors.New("drpc: connection lost")
	heartbeat       = buffer.Static([]byte(HeartbeatFrame))
)

// QueueOptions 使用装配方的实际参数，写时限为零时仍可通过关闭唤醒。
type QueueOptions struct {
	WriteQueueSize int
	WriteTimeout   time.Duration
}

type outbox struct {
	queue   chan *buffer.Buffer
	timeout time.Duration
}

func newOutbox(o QueueOptions) outbox {
	return outbox{make(chan *buffer.Buffer, max(128, o.WriteQueueSize)), o.WriteTimeout}
}

// submit 对成功和失败都接管本帧。队列永不由关闭方并发关闭，停止准入后再清理。
func (q outbox) submit(ctx, life context.Context, b *buffer.Buffer) error {
	err := q.put(ctx, life, b)
	if err != nil {
		b.Release()
	}
	return err
}

func (q outbox) put(ctx, life context.Context, b *buffer.Buffer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if life.Err() != nil {
		return net.ErrClosed
	}
	if b.Len() > MaxFrameSize {
		return transport.ErrMessageTooLarge
	}
	select {
	case q.queue <- b:
		return nil
	default:
	}
	var timeout <-chan time.Time
	if q.timeout > 0 {
		timer := time.NewTimer(q.timeout)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case q.queue <- b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-life.Done():
		return net.ErrClosed
	case <-timeout:
		return ErrWriteTimeout
	}
}

// 只在发送者和写者均退出后调用。
func (q outbox) discard() {
	for len(q.queue) > 0 {
		(<-q.queue).Release()
	}
}

// exchange 用一个读者和一个写者处理同一条物理连接。任一侧退出都中断另一侧。
func (q outbox) exchange(life context.Context, conn net.Conn, client bool, read func(context.Context)) {
	ctx, cancel := context.WithCancel(life)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		q.write(ctx, conn, client)
	}()
	closed := make(chan struct{})
	context.AfterFunc(ctx, func() { _ = conn.Close(); close(closed) })
	read(ctx)
	cancel()
	<-closed
	<-done
}

func (q outbox) write(ctx context.Context, conn net.Conn, client bool) {
	var (
		batch    buffer.Batch
		ticks    <-chan time.Time
		deadline time.Time
		last     = time.Now()
		timer    *time.Timer
	)
	if client {
		timer = time.NewTimer(heartbeatInterval + rand.N(heartbeatInterval))
		defer timer.Stop()
		ticks = timer.C
	}
	for ctx.Err() == nil {
		var b *buffer.Buffer
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			timer.Reset(heartbeatInterval)
			if time.Since(last) < heartbeatInterval {
				continue
			}
			b = heartbeat
		case b = <-q.queue:
		}
		if q.timeout > 0 {
			now := time.Now()
			if now.Add(q.timeout / 2).After(deadline) {
				deadline = now.Add(q.timeout)
				_ = conn.SetWriteDeadline(deadline)
			}
		}
		if batch.Write(conn, b, q.queue) != nil {
			return
		}
		if client {
			last = time.Now()
		}
	}
}

// 握手和普通响应共用读缓冲，避免丢弃预读的恢复回执。
func reader(conn net.Conn) *bufio.Reader { return bufio.NewReaderSize(conn, 1<<16) }
