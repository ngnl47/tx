// Package network 提供独立的安全 KCP 接入，不管理登录、角色归属或玩法状态。
package network

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/handshake"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// KCPOptions 的授权期限从接入开始计算，成功 Bind 后停止。
type KCPOptions struct {
	Address, PrivateKey         string
	MaxConnections, BufferBytes int
	Timeout                     time.Duration
}

// Hooks 属于单条物理连接。Receive 仅交付握手后的独立明文；Disconnect 在收发退出后执行。
type Hooks struct {
	Receive    func(route, seq int32, body []byte) error
	Disconnect func()
}

type KCPServer struct {
	server   network.Server
	security *handshake.Server
}

// Conn 只持有本次接入的身份。握手和收包由读协程独占，发送并发按加密计数串行。
type Conn struct {
	raw     *network.Conn
	codec   *packet.Codec
	hooks   Hooks
	pending *handshake.Pending
	session atomic.Pointer[handshake.Session]
	send    sync.Mutex
}

// NewKCPServer 在监听前校验密钥。接入回调按物理连接创建一次，不能同步等待本连接退出。
func NewKCPServer(opts KCPOptions, accept func(*Conn) Hooks) (*KCPServer, error) {
	if accept == nil {
		return nil, transport.ErrInvalidArgument
	}
	signer, err := handshake.PrivateKey([]byte(opts.PrivateKey))
	if err != nil {
		return nil, err
	}
	codec, err := packet.NewClientCodec(opts.BufferBytes)
	if err != nil {
		return nil, err
	}
	s := &KCPServer{security: handshake.NewServer(signer)}
	s.server = network.Server{Protocol: network.KCP, Address: opts.Address, MaxConnections: opts.MaxConnections,
		Options: network.Options{Codec: codec, AuthorizeTimeout: opts.Timeout, WriteTimeout: opts.Timeout, CloseTimeout: opts.Timeout, HeartbeatInterval: 10 * time.Second}}
	s.server.Hooks = network.Hooks{
		Connect: func(raw *network.Conn) {
			c := &Conn{raw: raw, codec: codec}
			raw.Attr().Store(s, c)
			c.hooks = accept(c)
		},
		Handshake: func(raw *network.Conn, b *buffer.Buffer) {
			defer b.Release()
			v, _ := raw.Attr().Load(s)
			c := v.(*Conn)
			if err := c.handshake(s.security, b); err != nil {
				c.Shutdown()
			}
		},
		Receive: func(raw *network.Conn, b *buffer.Buffer) {
			defer b.Release()
			v, _ := raw.Attr().Load(s)
			c := v.(*Conn)
			if err := c.receive(b); err != nil {
				c.Shutdown()
			}
		},
		Disconnect: func(raw *network.Conn) {
			// 监听停止可能早于 Connect，此时尚未创建接入状态。
			if v, ok := raw.Attr().LoadAndDelete(s); ok {
				if fn := v.(*Conn).hooks.Disconnect; fn != nil {
					fn()
				}
			}
		},
	}
	return s, nil
}

func (s *KCPServer) Start() error { return s.server.Start() }
func (s *KCPServer) Stop() error  { return s.server.Stop() }
func (s *KCPServer) Addr() string { return s.server.Addr() }

func (c *Conn) ID() int64       { return c.raw.ID() }
func (c *Conn) Connected() bool { return c.raw.State() == network.Open && c.session.Load() != nil }

// Shutdown 只发出关闭信号，可以在本连接的回调内调用。
func (c *Conn) Shutdown() { c.raw.Shutdown(true) }

func (c *Conn) Bind(uid int64) error {
	if !c.Connected() {
		return net.ErrClosed
	}
	return c.raw.Bind(uid)
}

func (c *Conn) handshake(server *handshake.Server, b *buffer.Buffer) error {
	if c.session.Load() != nil {
		return transport.ErrInvalidMessage
	}
	frame, err := c.codec.ExtractHandshake(b)
	if err != nil {
		return err
	}
	if c.pending != nil {
		session, err := server.Confirm(c.pending, frame)
		if err == nil {
			c.pending = nil
			c.session.Store(session)
		}
		return err
	}
	pending, response, err := server.Accept(frame)
	if err != nil {
		return err
	}
	if err = c.raw.SendHandshake(response); err != nil {
		return err
	}
	c.pending = pending
	return nil
}

func (c *Conn) receive(b *buffer.Buffer) error {
	session := c.session.Load()
	if session == nil || c.hooks.Receive == nil {
		return transport.ErrInvalidMessage
	}
	route, seq, data, err := c.codec.ExtractMessage(b)
	if err != nil {
		return err
	}
	body, err := session.OpenMessage(nil, data, handshake.ClientToServer, route, seq)
	if err != nil {
		return err
	}
	return c.hooks.Receive(route, seq, body)
}

// SendIf 在发送锁内复核资格，回调必须只读且不得重入。成功仅代表本地发送队列接纳。
func (c *Conn) SendIf(route, seq int32, body []byte, eligible func() bool) error {
	c.send.Lock()
	defer c.send.Unlock()
	if !c.Connected() || eligible != nil && !eligible() {
		return net.ErrClosed
	}
	sealed, err := c.session.Load().SealMessage(nil, body, handshake.ServerToClient, route, seq)
	if err != nil {
		return err
	}
	return c.raw.SendMessage(route, seq, buffer.Wrap(sealed))
}
