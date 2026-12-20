package drpc

import (
	"bufio"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"golang.org/x/sync/errgroup"
)

// ClientOptions 由 Link 传入。FaultRecoveryTime 仅在需要抑制故障后立即拨号的模式下设置。
type ClientOptions struct {
	QueueOptions
	ID                string
	Kind              Kind
	ConnNum           int
	DialTimeout       time.Duration
	DialRetryTimes    int
	CallTimeout       time.Duration
	FaultRecoveryTime time.Duration
}

// Client 的每个位置独立持有发送队列、等待表和握手代号。重连不重新提交已经写过的批次。
type Client struct {
	address   string
	opts      ClientOptions
	ctx       context.Context
	cancel    context.CancelFunc
	slots     []slot
	next, seq atomic.Uint64
	admission sync.RWMutex
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// 同一进程重新创建客户端时不能继承先前客户端尚未交付的回执。
var epochs atomic.Uint64

type slot struct {
	client *Client
	epoch  uint64
	outbox
	mu         sync.Mutex
	online     bool
	opening    *attempt
	retryAfter time.Time
	pending    map[uint64]chan Frame
}

type attempt struct {
	done chan struct{}
	err  error
}

// Dial 在所有连接握手通过后交付，建立上下文只控制构造期。部分失败关闭已建连接。
func Dial(ctx context.Context, address string, opts ClientOptions) (*Client, error) {
	if opts.ConnNum < 1 || opts.ID == "" {
		return nil, transport.ErrInvalidArgument
	}
	c := &Client{address: address, opts: opts, slots: make([]slot, opts.ConnNum)}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	group, initial := errgroup.WithContext(ctx)
	for i := range c.slots {
		s := &c.slots[i]
		s.client, s.epoch, s.outbox = c, epochs.Add(1), newOutbox(opts.QueueOptions)
		s.pending = make(map[uint64]chan Frame)
		group.Go(func() error { return s.ensure(initial) })
	}
	if err := group.Wait(); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Close 先唤醒建连、队满和回执等待，再等待所有队列使用者退出。未写帧允许丢弃。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.cancel()
		c.admission.Lock()
		c.admission.Unlock()
		c.wg.Wait()
		for i := range c.slots {
			s := &c.slots[i]
			s.mu.Lock()
			s.failCalls()
			s.mu.Unlock()
			s.discard()
		}
	})
	return nil
}

func (s *slot) ensure(ctx context.Context) error {
	s.mu.Lock()
	if s.online {
		s.mu.Unlock()
		return nil
	}
	if time.Now().Before(s.retryAfter) {
		s.mu.Unlock()
		return ErrDisconnected
	}
	a := s.open()
	s.mu.Unlock()
	select {
	case <-a.done:
		return a.err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.client.ctx.Done():
		return net.ErrClosed
	}
}

// 在位置锁内发起一次建连。由提交者或上一代读写任务持有关闭等待计数。
func (s *slot) open() *attempt {
	if s.opening != nil {
		return s.opening
	}
	a := &attempt{done: make(chan struct{})}
	s.opening = a
	s.client.wg.Go(func() { s.run(a) })
	return a
}

// run 持有从握手到读写完全退出的等待计数。
//
//	建连成功 → 唤醒发送者 → 交付响应 → 两端读写退出 → 未关闭时重连
//	建连耗尽 → 唤醒本位置全部等待者 → 由后续提交按故障恢复时间决定再拨
func (s *slot) run(a *attempt) {
	c := s.client
	conn, r, err := s.connect()
	s.mu.Lock()
	s.opening = nil
	s.online = err == nil
	if err != nil {
		s.retryAfter = time.Now().Add(c.opts.FaultRecoveryTime)
		s.failCalls()
	}
	a.err = err
	close(a.done)
	s.mu.Unlock()
	if err != nil {
		return
	}

	s.exchange(c.ctx, conn, true, func(context.Context) {
		for {
			f, err := Read(r)
			if err != nil {
				return
			}
			if f.Heartbeat {
				continue
			}
			s.mu.Lock()
			ch := s.pending[f.Seq]
			if ch != nil {
				delete(s.pending, f.Seq)
				ch <- f
			}
			s.mu.Unlock()
			if ch == nil {
				f.Body.Release()
			}
		}
	})
	s.mu.Lock()
	s.online = false
	if c.ctx.Err() == nil {
		s.open()
	}
	s.mu.Unlock()
}

func (s *slot) connect() (net.Conn, *bufio.Reader, error) {
	c := s.client
	delay := 5 * time.Millisecond
	for i := 0; ; i++ {
		conn, r, err := s.handshake()
		if err == nil {
			return conn, r, nil
		}
		if n := c.opts.DialRetryTimes; n >= 0 && i >= n {
			return nil, nil, err
		}
		select {
		case <-c.ctx.Done():
			return nil, nil, net.ErrClosed
		case <-time.After(delay):
		}
		delay = min(delay*2, time.Second)
	}
}

func (s *slot) handshake() (net.Conn, *bufio.Reader, error) {
	c := s.client
	ctx := c.ctx
	if d := c.opts.DialTimeout; d > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", c.address)
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	r := reader(conn)
	req := EncodeHandshake(1, c.opts.Kind, c.opts.ID, s.epoch)
	_, err = conn.Write(req.Bytes())
	req.Release()
	if err == nil {
		var f Frame
		f, err = Read(r)
		if err == nil {
			if f.Command != Handshake || f.Seq != 1 {
				err = transport.ErrInvalidMessage
			} else {
				err = statusError(f.Body)
			}
			if f.Body != nil {
				f.Body.Release()
			}
		}
	}
	stop()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, r, nil
}

// failCalls 在持锁或整体退出后使用。连接中断不能证明远端没有执行。
func (s *slot) failCalls() {
	for seq, ch := range s.pending {
		delete(s.pending, seq)
		close(ch)
	}
}

// 入队前登记非零 Seq，入队后只有写者或关闭清理拥有请求正文。
// 同一 CID 的上行和事件、同一目标的普通单播固定选路。其余命令轮询。
//
//	选路 → 等待握手 → 确认请求登记 Seq → 提交
//	提交失败 → 释放请求并移除等待
//	提交成功 → 单向立即返回，确认请求等待回执或结束等待
func (c *Client) send(ctx context.Context, index int64, cmd Command, seq uint64, b *buffer.Buffer) (*buffer.Buffer, error) {
	c.admission.RLock()
	if c.ctx.Err() != nil || ctx.Err() != nil {
		c.admission.RUnlock()
		b.Release()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, net.ErrClosed
	}
	key := uint64(index)
	if index < 0 {
		key = c.next.Add(1) - 1
	}
	s := &c.slots[key%uint64(len(c.slots))]
	if err := s.ensure(ctx); err != nil {
		c.admission.RUnlock()
		b.Release()
		return nil, err
	}
	var ch chan Frame
	if seq != 0 {
		ch = make(chan Frame, 1)
		s.mu.Lock()
		if !s.online {
			s.mu.Unlock()
			c.admission.RUnlock()
			b.Release()
			return nil, ErrDisconnected
		}
		s.pending[seq] = ch
		s.mu.Unlock()
	}
	err := s.submit(ctx, c.ctx, b)
	c.admission.RUnlock()
	if seq == 0 {
		return nil, err
	}
	if err != nil {
		s.forget(seq, ch)
		return nil, err
	}
	if c.opts.CallTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.opts.CallTimeout)
		defer cancel()
	}
	select {
	case f, ok := <-ch:
		if !ok {
			return nil, ErrDisconnected
		}
		if f.Command != cmd {
			f.Body.Release()
			return nil, transport.ErrInvalidMessage
		}
		return f.Body, nil
	case <-ctx.Done():
		s.forget(seq, ch)
		return nil, ctx.Err()
	case <-c.ctx.Done():
		s.forget(seq, ch)
		return nil, net.ErrClosed
	}
}

// 与回执交接使用同一把锁，处理取消恰好撞上已交付响应的情况。
func (s *slot) forget(seq uint64, ch chan Frame) {
	s.mu.Lock()
	delete(s.pending, seq)
	s.mu.Unlock()
	select {
	case f, ok := <-ch:
		if ok {
			f.Body.Release()
		}
	default:
	}
}
