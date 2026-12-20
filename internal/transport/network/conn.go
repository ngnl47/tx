// Package network 承载 WS、KCP 和回归所用 TCP 的物理连接，不管理逻辑会话。
// 来源为 Due network/{ws,kcp,tcp}，许可见 tx/third_party/due/LICENSE。
package network

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
)

var (
	ErrWriteTimeout = errors.New("write timeout")
	ErrClosing      = errors.New("connection is closing")
)

// Hooks 在启动前装配。Connect 先于本连接的收包，Disconnect 等收发均退出后执行。
// Handshake 和 Receive 各接管一份缓冲。回调内需要断开时调用 Shutdown，不等待自身退出。
type Hooks struct {
	Connect    func(*Conn)
	Handshake  func(*Conn, *buffer.Buffer)
	Receive    func(*Conn, *buffer.Buffer)
	Heartbeat  func(*Conn, int64)
	Disconnect func(*Conn)
}

// Options 由接入方传入实际包头配置。时限为零时关闭对应定时器。
type Options struct {
	Codec             *packet.Codec
	Hooks             Hooks
	WriteQueueSize    int
	WriteTimeout      time.Duration
	CloseTimeout      time.Duration
	HeartbeatInterval time.Duration
	AuthorizeTimeout  time.Duration
}

type State int32

const (
	Open State = iota + 1
	Closing
	Closed
)

// Conn 的身份在物理连接期间固定，重连创建新句柄。复用帧缓冲，不回收身份对象。
type Conn struct {
	id     int64
	opts   *Options
	socket socket
	server bool
	attrs  sync.Map
	state  atomic.Int32
	last   atomic.Int64
	auth   sync.Mutex
	uid    atomic.Int64
	timer  *time.Timer

	admission sync.RWMutex
	send      chan *buffer.Buffer
	stopping  chan struct{}
	readDone  chan struct{}
	done      chan struct{}
	deadline  *time.Timer
	interrupt sync.Once
	closeErr  error
}

func newConn(id int64, s socket, opts *Options, server bool) *Conn {
	n := opts.WriteQueueSize
	if n == 0 {
		n = 1024
	}
	c := &Conn{
		id: id, opts: opts, socket: s, server: server,
		send:     make(chan *buffer.Buffer, max(128, n)),
		stopping: make(chan struct{}), readDone: make(chan struct{}), done: make(chan struct{}),
	}
	c.state.Store(int32(Open))
	c.last.Store(time.Now().UnixNano())
	return c
}

func (c *Conn) ID() int64             { return c.id }
func (c *Conn) UID() int64            { return c.uid.Load() }
func (c *Conn) State() State          { return State(c.state.Load()) }
func (c *Conn) Attr() *sync.Map       { return &c.attrs }
func (c *Conn) LocalAddr() net.Addr   { return c.socket.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr  { return c.socket.RemoteAddr() }
func (c *Conn) Done() <-chan struct{} { return c.done }

func (c *Conn) Bind(uid int64) error {
	c.auth.Lock()
	defer c.auth.Unlock()
	if c.State() == Closed {
		return net.ErrClosed
	}
	c.uid.Store(uid)
	c.resetTimer()
	return nil
}

func (c *Conn) Unbind() error { return c.Bind(0) }

// 在 auth 锁内替换计时器，已触发的旧回调不能结束后一次授权。
func (c *Conn) resetTimer() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	if d := c.opts.AuthorizeTimeout; d > 0 && c.server && c.uid.Load() == 0 && c.State() == Open {
		var timer *time.Timer
		timer = time.AfterFunc(d, func() {
			c.auth.Lock()
			if c.timer == timer {
				c.Shutdown(true)
			}
			c.auth.Unlock()
		})
		c.timer = timer
	}
}

// SendMessage 接管正文，封包或入队失败时在本层归还，成功仅表示本地接纳。
func (c *Conn) SendMessage(route, seq int32, body *buffer.Buffer) error {
	frame, err := c.opts.Codec.PackMessage(route, seq, body)
	if err != nil {
		if body != nil {
			body.Release()
		}
		return err
	}
	return c.sendFrame(frame)
}

// SendHandshake 发送独立握手帧。成功后不得改写 data。
func (c *Conn) SendHandshake(data []byte) error {
	frame, err := c.opts.Codec.PackHandshake(data)
	if err != nil {
		return err
	}
	return c.sendFrame(frame)
}

func (c *Conn) sendFrame(frame *buffer.Buffer) error {
	err := c.Push(frame)
	if err != nil {
		frame.Release()
	}
	return err
}

// Push 成功只表示本地接管一份所有权。失败时缓冲仍归调用方，队满超时不关闭连接。
func (c *Conn) Push(b *buffer.Buffer) error {
	if b.Len() == 0 {
		return transport.ErrInvalidMessage
	}
	c.admission.RLock()
	defer c.admission.RUnlock()
	switch c.State() {
	case Closed:
		return net.ErrClosed
	case Closing:
		return ErrClosing
	}
	select {
	case c.send <- b:
		return nil
	default:
	}
	var timeout <-chan time.Time
	if d := c.opts.WriteTimeout; d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case c.send <- b:
		return nil
	case <-c.stopping:
		return net.ErrClosed
	case <-timeout:
		return ErrWriteTimeout
	}
}

func (c *Conn) interruptIO() {
	c.interrupt.Do(func() { c.closeErr = c.socket.Close() })
}

// Shutdown 封闭准入并唤醒等待发送者，再关闭队列。强制关闭可打断正在进行的排水。
func (c *Conn) Shutdown(force bool) {
	if c.state.CompareAndSwap(int32(Open), int32(Closing)) {
		if d := c.opts.CloseTimeout; !force && d > 0 {
			// 由写者收尾时停止。超时只中断 I/O，不替代实际退出。
			c.deadline = time.AfterFunc(d, c.interruptIO)
		}
		close(c.stopping)
		c.admission.Lock()
		close(c.send)
		c.admission.Unlock()
	}
	if force {
		c.interruptIO()
	}
}

// Close 等到读写和断开回调均已结束。不能从该连接的回调中同步调用。
func (c *Conn) Close(force bool) error {
	c.Shutdown(force)
	<-c.done
	return c.closeErr
}

// CloseIf 仅允许指定的原连接被强制关闭。
func (c *Conn) CloseIf(id int64) error {
	if c.id != id || c.State() == Closed {
		return net.ErrClosed
	}
	return c.Close(true)
}

func (c *Conn) read() {
	defer close(c.readDone)
	h := c.opts.Hooks
	if c.State() == Open {
		c.auth.Lock()
		c.resetTimer()
		c.auth.Unlock()
		if h.Connect != nil {
			h.Connect(c)
		}
	}
	for i := 0; c.State() == Open; {
		typ, stamp, b, err := c.socket.read(c.opts.Codec)
		if err != nil {
			c.Shutdown(true)
			return
		}
		if c.State() != Open {
			if b != nil {
				b.Release()
			}
			return
		}
		if typ == packet.FrameHeartbeat {
			if c.opts.HeartbeatInterval > 0 {
				c.last.Store(time.Now().UnixNano())
			}
			if c.server {
				_ = c.sendFrame(c.opts.Codec.PackHeartbeat(true))
			}
			if h.Heartbeat != nil {
				h.Heartbeat(c, stamp)
			}
			continue
		}
		i++
		if c.opts.HeartbeatInterval > 0 && i%10 == 0 {
			c.last.Store(time.Now().UnixNano())
		}
		fn := h.Receive
		if typ == packet.FrameHandshake && h.Handshake != nil {
			fn = h.Handshake
		}
		if fn == nil {
			b.Release()
		} else {
			fn(c, b)
		}
	}
}

func (c *Conn) write() {
	var ticks <-chan time.Time
	if d := c.opts.HeartbeatInterval; d > 0 {
		t := time.NewTicker(d)
		defer t.Stop()
		ticks = t.C
	}
	for {
		var b *buffer.Buffer
		select {
		case b = <-c.send:
			if b == nil {
				return
			}
		case now := <-ticks:
			if now.UnixNano()-c.last.Load() > int64(2*c.opts.HeartbeatInterval) {
				return
			}
			if c.server {
				continue
			}
			b = c.opts.Codec.PackHeartbeat(false)
		}
		if d := c.opts.WriteTimeout; d > 0 {
			_ = c.socket.SetWriteDeadline(time.Now().Add(d))
		}
		if err := c.socket.write(b, c.send); err != nil {
			return
		}
	}
}

// 写协程负责唯一收尾。关闭读端，归还未写出的缓冲，等待最后一次接入回调退出。
func (c *Conn) run() {
	go c.read()
	c.write()
	c.Shutdown(true)
	c.state.Store(int32(Closed))
	for b := range c.send {
		b.Release()
	}
	// 读到队列关闭后，关闭方在关队列前设置的时限已经可见。
	if c.deadline != nil {
		c.deadline.Stop()
	}
	<-c.readDone
	c.auth.Lock()
	c.resetTimer()
	c.auth.Unlock()
	if fn := c.opts.Hooks.Disconnect; fn != nil {
		fn(c)
	}
	close(c.done)
}
