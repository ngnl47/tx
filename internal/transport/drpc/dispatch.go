package drpc

import (
	"context"

	"github.com/ngnl47/tx/internal/transport/buffer"
)

type StateProvider interface {
	GetState() (State, error)
	SetState(State) error
}

// NodeProvider 按握手身份区分上行和内部投递。Deliver 一经调用即接管正文，包括拒绝分支。
type NodeProvider interface {
	StateProvider
	Trigger(context.Context, string, int64, int64, Event) error
	Deliver(context.Context, string, string, int64, int64, *buffer.Buffer) error
}

// GateProvider 接管推送和广播正文。控制指令不持有接收缓冲。
type GateProvider interface {
	StateProvider
	Bind(context.Context, int64, int64) error
	Unbind(context.Context, int64) error
	GetIP(context.Context, Session, int64) (string, error)
	IsOnline(context.Context, Session, int64) (bool, error)
	Stat(context.Context, Session) (int64, error)
	Disconnect(context.Context, Session, int64, bool) error
	Push(context.Context, Session, int64, bool, *buffer.Buffer) error
	Multicast(context.Context, Session, []int64, bool, *buffer.Buffer) (int64, error)
	Broadcast(context.Context, Session, bool, *buffer.Buffer) (int64, error)
	Publish(context.Context, string, bool, *buffer.Buffer) (int64, error)
	Subscribe(context.Context, Session, []int64, string) error
	Unsubscribe(context.Context, Session, []int64, string) error
}

// 解码成功才转移正文所有权。单向命令没有确认，解码失败不伪造业务结果。
func (s *Server) dispatch(from peer, f Frame) *buffer.Buffer {
	b := f.Body
	defer func() {
		if b != nil {
			b.Release()
		}
	}()
	// 发送端取消只结束本地等待，连接断开不撤销已交付的业务。
	ctx := context.Background()
	var err error
	var count int64
	switch f.Command {
	case GetState, SetState:
		var p StateProvider = s.node
		if p == nil {
			p = s.gate
		}
		if f.Command == GetState {
			if DecodeGetState(b.Bytes()) != nil {
				return nil
			}
			state, err := p.GetState()
			if f.Seq == 0 {
				return nil
			}
			return EncodeState(f.Seq, ResultCode(err), state)
		}
		state, e := DecodeSetState(b.Bytes())
		if e != nil {
			return nil
		}
		err = p.SetState(state)
	case Deliver:
		if s.node == nil {
			return nil
		}
		var gid, nid string
		switch from.kind {
		case Gate:
			gid = from.id
		case Node:
			nid = from.id
		default:
			return nil
		}
		cid, uid, e := DecodeDeliver(b)
		if e != nil {
			return nil
		}
		b = nil
		err = s.node.Deliver(ctx, gid, nid, cid, uid, f.Body)
	case Trigger:
		if s.node == nil || from.kind != Gate {
			return nil
		}
		event, cid, uid, e := DecodeTrigger(b.Bytes())
		if e != nil {
			return nil
		}
		err = s.node.Trigger(ctx, from.id, cid, uid, event)
	default:
		p := s.gate
		if p == nil {
			return nil
		}
		switch f.Command {
		case Bind:
			cid, uid, e := DecodeBind(b.Bytes())
			if e != nil {
				return nil
			}
			err = p.Bind(ctx, cid, uid)
		case Unbind:
			uid, e := DecodeUnbind(b.Bytes())
			if e != nil {
				return nil
			}
			err = p.Unbind(ctx, uid)
		case Disconnect:
			kind, id, force, e := DecodeDisconnect(b.Bytes())
			if e != nil {
				return nil
			}
			err = p.Disconnect(ctx, kind, id, force)
		case Stat:
			kind, e := DecodeStat(b.Bytes())
			if e != nil {
				return nil
			}
			count, err = p.Stat(ctx, kind)
		case GetIP, IsOnline:
			kind, id, e := DecodeTarget(b.Bytes())
			if e != nil {
				return nil
			}
			if f.Command == GetIP {
				ip, e := p.GetIP(ctx, kind, id)
				if f.Seq == 0 {
					return nil
				}
				return EncodeIP(f.Seq, ResultCode(e), ip)
			}
			online, e := p.IsOnline(ctx, kind, id)
			if f.Seq == 0 {
				return nil
			}
			return EncodeOnline(f.Seq, ResultCode(e), online)
		case Push:
			kind, id, disconnect, e := DecodePush(b)
			if e != nil {
				return nil
			}
			b = nil
			err = p.Push(ctx, kind, id, disconnect, f.Body)
		case Multicast:
			kind, ids, disconnect, e := DecodeMulticast(b)
			if e != nil {
				return nil
			}
			b = nil
			count, err = p.Multicast(ctx, kind, ids, disconnect, f.Body)
		case Broadcast:
			kind, disconnect, e := DecodeBroadcast(b)
			if e != nil {
				return nil
			}
			b = nil
			count, err = p.Broadcast(ctx, kind, disconnect, f.Body)
		case Publish:
			name, disconnect, e := DecodePublish(b)
			if e != nil {
				return nil
			}
			b = nil
			count, err = p.Publish(ctx, name, disconnect, f.Body)
		case Subscribe, Unsubscribe:
			kind, ids, name, e := DecodeSubscription(b.Bytes())
			if e != nil {
				return nil
			}
			if f.Command == Subscribe {
				err = p.Subscribe(ctx, kind, ids, name)
			} else {
				err = p.Unsubscribe(ctx, kind, ids, name)
			}
		default:
			return nil
		}
	}
	if f.Seq == 0 {
		return nil
	}
	switch f.Command {
	case Stat, Multicast, Broadcast, Publish:
		return EncodeCount(f.Command, f.Seq, ResultCode(err), uint64(count))
	default:
		return EncodeStatus(f.Command, f.Seq, ResultCode(err))
	}
}
