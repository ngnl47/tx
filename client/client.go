// Package client 提供独立的 WebSocket 和安全 KCP 客户端，不管理登录或逻辑会话。
package client

import (
	"context"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	native "github.com/ngnl47/tx/internal/transport/client"
	"github.com/ngnl47/tx/internal/transport/handshake"
	"github.com/ngnl47/tx/internal/transport/network"
	"github.com/ngnl47/tx/internal/transport/packet"
)

const (
	WS  = "ws"
	KCP = "kcp"
)

// Options 按客户端固定协议与包长。KCP 必须提供受信任的 PEM 公钥。
type Options struct {
	Protocol          string
	BufferBytes       int
	PublicKey         string
	Timeout           time.Duration
	HeartbeatInterval time.Duration
}

// Message 正文发送后只读，接收时仅在回调内借用。
type Message = native.Message
type Hooks = native.Hooks

// Client 可以并发拨号。所有者退出时调用 Close 等待物理连接和回调全部结束。
type Client = native.Client

// Conn 仅代表本次拨号。Send 成功表示本地接纳，不确认远端处理结果。
type Conn = native.Conn

func New(ctx context.Context, opts Options) (*Client, error) {
	codec, err := packet.NewClientCodec(opts.BufferBytes)
	if err != nil {
		return nil, err
	}
	o := native.Options{Codec: codec, DialTimeout: opts.Timeout, WriteTimeout: opts.Timeout, CloseTimeout: opts.Timeout, HeartbeatInterval: opts.HeartbeatInterval}
	switch opts.Protocol {
	case WS:
		o.Protocol = network.WS
	case KCP:
		o.Protocol = network.KCP
		o.Verifier, err = handshake.PublicKey([]byte(opts.PublicKey))
		if err != nil {
			return nil, err
		}
	default:
		return nil, transport.ErrInvalidArgument
	}
	return native.New(ctx, o), nil
}
