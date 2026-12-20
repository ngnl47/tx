package drpc

import (
	"context"

	"github.com/ngnl47/tx/internal/transport/buffer"
)

// 零序号仅用于单向投递。握手的固定序号在业务读写开始前已单独结算。
func (c *Client) sequence() uint64 {
	if n := c.seq.Add(1); n != 0 {
		return n
	}
	return c.seq.Add(1)
}

func statusError(b *buffer.Buffer) error {
	code, err := DecodeStatus(b.Bytes())
	if err != nil {
		return err
	}
	return code.Err()
}

func (c *Client) status(ctx context.Context, cmd Command, seq uint64, b *buffer.Buffer) error {
	res, err := c.send(ctx, -1, cmd, seq, b)
	if err != nil {
		return err
	}
	err = statusError(res)
	res.Release()
	return err
}

func (c *Client) count(ctx context.Context, cmd Command, seq uint64, b *buffer.Buffer) (int64, error) {
	res, err := c.send(ctx, -1, cmd, seq, b)
	if err != nil || seq == 0 {
		return 0, err
	}
	code, n, err := DecodeCount(res.Bytes())
	res.Release()
	if err != nil {
		return 0, err
	}
	return int64(n), code.Err()
}

// Deliver、Push 及批量命令无论成功或失败都接管一份正文。业务超时不能归还这一份。
func (c *Client) Deliver(ctx context.Context, cid, uid int64, body *buffer.Buffer) error {
	_, err := c.send(ctx, cid, Deliver, 0, EncodeDeliver(0, cid, uid, body))
	return err
}

func (c *Client) Trigger(ctx context.Context, event Event, cid, uid int64) error {
	_, err := c.send(ctx, cid, Trigger, 0, EncodeTrigger(0, event, cid, uid))
	return err
}

func (c *Client) Push(ctx context.Context, kind Session, target int64, disconnect bool, body *buffer.Buffer, ack bool) error {
	if !ack {
		_, err := c.send(ctx, target, Push, 0, EncodePush(0, kind, target, disconnect, body))
		return err
	}
	seq := c.sequence()
	return c.status(ctx, Push, seq, EncodePush(seq, kind, target, disconnect, body))
}

func (c *Client) Multicast(ctx context.Context, kind Session, targets []int64, disconnect bool, body *buffer.Buffer, ack bool) (int64, error) {
	var seq uint64
	if ack {
		seq = c.sequence()
	}
	b, err := EncodeMulticast(seq, kind, targets, disconnect, body)
	if err != nil {
		body.Release()
		return 0, err
	}
	return c.count(ctx, Multicast, seq, b)
}

func (c *Client) Broadcast(ctx context.Context, kind Session, disconnect bool, body *buffer.Buffer, ack bool) (int64, error) {
	var seq uint64
	if ack {
		seq = c.sequence()
	}
	return c.count(ctx, Broadcast, seq, EncodeBroadcast(seq, kind, disconnect, body))
}

func (c *Client) Publish(ctx context.Context, channel string, disconnect bool, body *buffer.Buffer, ack bool) (int64, error) {
	var seq uint64
	if ack {
		seq = c.sequence()
	}
	b, err := EncodePublish(seq, channel, disconnect, body)
	if err != nil {
		body.Release()
		return 0, err
	}
	return c.count(ctx, Publish, seq, b)
}

func (c *Client) Bind(ctx context.Context, cid, uid int64) error {
	seq := c.sequence()
	return c.status(ctx, Bind, seq, EncodeBind(seq, cid, uid))
}

func (c *Client) Unbind(ctx context.Context, uid int64) error {
	seq := c.sequence()
	return c.status(ctx, Unbind, seq, EncodeUnbind(seq, uid))
}

func (c *Client) Stat(ctx context.Context, kind Session) (int64, error) {
	seq := c.sequence()
	return c.count(ctx, Stat, seq, EncodeStat(seq, kind))
}

func (c *Client) Disconnect(ctx context.Context, kind Session, id int64, force bool) error {
	seq := c.sequence()
	return c.status(ctx, Disconnect, seq, EncodeDisconnect(seq, kind, id, force))
}

func (c *Client) Subscribe(ctx context.Context, kind Session, ids []int64, channel string) error {
	return c.subscription(ctx, Subscribe, kind, ids, channel)
}

func (c *Client) Unsubscribe(ctx context.Context, kind Session, ids []int64, channel string) error {
	return c.subscription(ctx, Unsubscribe, kind, ids, channel)
}

func (c *Client) subscription(ctx context.Context, cmd Command, kind Session, ids []int64, channel string) error {
	seq := c.sequence()
	b, err := EncodeSubscription(cmd, seq, kind, ids, channel)
	if err != nil {
		return err
	}
	return c.status(ctx, cmd, seq, b)
}

func (c *Client) GetIP(ctx context.Context, kind Session, target int64) (string, error) {
	seq := c.sequence()
	res, err := c.send(ctx, -1, GetIP, seq, EncodeTarget(GetIP, seq, kind, target))
	if err != nil {
		return "", err
	}
	code, value, err := DecodeIP(res.Bytes())
	res.Release()
	if err != nil {
		return "", err
	}
	return value, code.Err()
}

func (c *Client) IsOnline(ctx context.Context, kind Session, target int64) (bool, error) {
	seq := c.sequence()
	res, err := c.send(ctx, -1, IsOnline, seq, EncodeTarget(IsOnline, seq, kind, target))
	if err != nil {
		return false, err
	}
	code, value, err := DecodeOnline(res.Bytes())
	res.Release()
	if err != nil {
		return false, err
	}
	return value, code.Err()
}

func (c *Client) GetState(ctx context.Context) (State, error) {
	seq := c.sequence()
	res, err := c.send(ctx, -1, GetState, seq, EncodeGetState(seq))
	if err != nil {
		return Shut, err
	}
	code, value, err := DecodeState(res.Bytes())
	res.Release()
	if err != nil {
		return Shut, err
	}
	return value, code.Err()
}

func (c *Client) SetState(ctx context.Context, state State) error {
	seq := c.sequence()
	return c.status(ctx, SetState, seq, EncodeSetState(seq, state))
}
