package client

import (
	"runtime/debug"
	"sync"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/handshake"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/log"
)

// Conn 对应一次物理连接。读协程完成握手，通过 ready 交付后会话指针不再变化。
type Conn struct {
	owner     *Client
	raw       *network.Conn
	hooks     Hooks
	ready     chan error
	connected bool
	pending   *handshake.Client
	session   *handshake.Session
	send      sync.Mutex
}

func (c *Conn) connect(raw *network.Conn) {
	c.raw = raw
	if c.owner.opts.Verifier == nil {
		c.established(nil)
		return
	}
	h := handshake.NewClient(c.owner.opts.Verifier)
	hello, err := h.Hello()
	if err == nil {
		err = c.raw.SendHandshake(hello)
	}
	if err != nil {
		c.ready <- err
		return
	}
	c.pending = h
}

func (c *Conn) confirm(_ *network.Conn, frame *buffer.Buffer) {
	defer frame.Release()
	h := c.pending
	if h == nil {
		return
	}
	c.pending = nil
	data, err := c.owner.opts.Codec.ExtractHandshake(frame)
	if err == nil {
		var finish []byte
		c.session, finish, err = h.Handle(data)
		if err == nil {
			err = c.raw.SendHandshake(finish)
		}
	}
	c.established(err)
}

func (c *Conn) established(err error) {
	if err == nil {
		c.connected = true
		event(c.hooks.Connect)
	}
	c.ready <- err
}

func event(fn func()) {
	if fn != nil {
		defer recoverCallback()
		fn()
	}
}

func recoverCallback() {
	if v := recover(); v != nil {
		log.Error("客户端回调异常", "panic", v, "stack", string(debug.Stack()))
	}
}

func (c *Conn) disconnect(raw *network.Conn) {
	if c.connected {
		event(c.hooks.Disconnect)
	}
	c.owner.mu.Lock()
	delete(c.owner.conns, raw)
	c.owner.mu.Unlock()
}

func (c *Conn) receive(_ *network.Conn, frame *buffer.Buffer) {
	defer frame.Release()
	if !c.connected || c.hooks.Receive == nil {
		return
	}
	route, seq, data, err := c.owner.opts.Codec.ExtractMessage(frame)
	if err != nil {
		return
	}
	if c.session != nil {
		out := buffer.Alloc(0, max(1, len(data)))
		defer out.Release()
		data, err = c.session.OpenMessage(out.Bytes()[:0], data, handshake.ServerToClient, route, seq)
		if err != nil {
			return
		}
	}
	defer recoverCallback()
	c.hooks.Receive(Message{Route: route, Seq: seq, Data: data})
}

// Send 成功只表示本地接管。交出的正文保持只读，调用方不能改写或复用底层数组。
func (c *Conn) Send(m Message) error {
	codec := c.owner.opts.Codec
	var body *buffer.Buffer
	if c.session != nil {
		// 密文计数和入队须按同一顺序，避免并发发送超出接收窗口。
		c.send.Lock()
		defer c.send.Unlock()
		body = buffer.Alloc(codec.MessageHeadroom(), len(m.Data)+c.session.Overhead())
		if body == nil {
			return transport.ErrMessageTooLarge
		}
		if _, err := c.session.SealMessage(body.Bytes()[:0], m.Data, handshake.ClientToServer, m.Route, m.Seq); err != nil {
			body.Release()
			return err
		}
	} else {
		body = buffer.Wrap(m.Data)
	}
	return c.raw.SendMessage(m.Route, m.Seq, body)
}

// Close 停止发送并等待当前连接的收发与回调结束。
func (c *Conn) Close() error { return c.raw.Close(false) }

func (c *Conn) Done() <-chan struct{} { return c.raw.Done() }
