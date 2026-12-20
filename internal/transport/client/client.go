// Package client 管理独立客户端的物理连接、可选安全握手和逐连接回调。
// 来源为 Due cluster/client，许可见 tx/third_party/due/LICENSE。
package client

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/ngnl47/tx/internal/transport/handshake"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// Options 的时限与心跳由接入方传入。Verifier 非空时只接受安全会话。
type Options struct {
	Protocol          network.Protocol
	Codec             *packet.Codec
	Verifier          handshake.Signer
	DialTimeout       time.Duration
	WriteTimeout      time.Duration
	CloseTimeout      time.Duration
	HeartbeatInterval time.Duration
}

// Message 的正文由接入方编码。Receive 只在回调期间借用，保留时须复制。
type Message struct {
	Route, Seq int32
	Data       []byte
}

// Hooks 按连接串行交付。Connect 先于首条业务消息，Disconnect 等待收发退出。
// 回调可能在 Dial 返回前执行，不得在回调内同步等待自身关闭。
type Hooks struct {
	Connect    func()
	Receive    func(Message)
	Disconnect func()
}

// Client 持有已交付的连接。取消父上下文将中止拨号，退出时仍须调用 Close。
type Client struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	conns  map[*network.Conn]struct{}
	dials  sync.WaitGroup
}

func New(ctx context.Context, opts Options) *Client {
	ctx, cancel := context.WithCancel(ctx)
	return &Client{opts: opts, ctx: ctx, cancel: cancel, conns: make(map[*network.Conn]struct{})}
}

// Dial 拨号并等待接入。安全连接在验签成功、完成帧入队后交付，业务授权由上层处理。
// ctx 只约束本次拨号与握手。失败时先关闭本次物理连接并等待回调退出。
func (c *Client) Dial(ctx context.Context, addr string, hooks Hooks) (*Conn, error) {
	c.mu.Lock()
	if err := c.ctx.Err(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.dials.Add(1)
	c.mu.Unlock()
	defer c.dials.Done()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	o := c.opts
	conn := &Conn{owner: c, hooks: hooks, ready: make(chan error, 1)}
	d := network.Client{
		Protocol:    o.Protocol,
		DialTimeout: o.DialTimeout,
		Options: network.Options{
			Codec:             o.Codec,
			WriteTimeout:      o.WriteTimeout,
			CloseTimeout:      o.CloseTimeout,
			HeartbeatInterval: o.HeartbeatInterval,
			Hooks: network.Hooks{
				Connect:    conn.connect,
				Handshake:  conn.confirm,
				Receive:    conn.receive,
				Disconnect: conn.disconnect,
			},
		},
	}
	raw, err := d.Dial(ctx, addr)
	if err != nil {
		return nil, err
	}

	// 连接从拨号方移交给 Client 时与 Close、断开注销互斥，关停不会漏掉在途拨号。
	if err = conn.await(ctx, raw); err == nil {
		c.mu.Lock()
		switch {
		case ctx.Err() != nil:
			err = ctx.Err()
		case c.ctx.Err() != nil:
			err = c.ctx.Err()
		case raw.State() != network.Open:
			err = net.ErrClosed
		default:
			c.conns[raw] = struct{}{}
		}
		c.mu.Unlock()
	}
	if err != nil {
		_ = raw.Close(true)
		return nil, err
	}
	return conn, nil
}

func (c *Conn) await(ctx context.Context, raw *network.Conn) error {
	if c.owner.opts.Verifier != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	select {
	case err := <-c.ready:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-raw.Done():
		return net.ErrClosed
	}
}

// Close 封闭拨号，通知所有连接同时开始排水，再等待回调和在途拨号退出。
func (c *Client) Close() {
	c.cancel()
	c.mu.Lock()
	active := make([]*network.Conn, 0, len(c.conns))
	for raw := range c.conns {
		active = append(active, raw)
	}
	c.mu.Unlock()
	for _, raw := range active {
		raw.Shutdown(false)
	}
	for _, raw := range active {
		<-raw.Done()
	}
	c.dials.Wait()
}
