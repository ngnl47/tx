package node

import (
	"context"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
)

// Deliver 提交跨 Node 的单向消息。调用者只取得本地发送结果。
func (n *Node) Deliver(ctx context.Context, nid string, uid int64, m link.Message) error {
	if n.State() == membership.Shut {
		return ErrNodeShutdown
	}
	if nid == n.opts.ID {
		return ErrIllegalOperation
	}
	// Tell 直接交出业务正文，路由和序号在单向头中，不再加一层客户端包头。
	return n.nodes.Tell(ctx, nid, uid, m.Route, m.Seq, buffer.Wrap(m.Data))
}

// receive 只交给单向监听器，握手和解帧已经核对来源方向与命令。
func (n *Node) receive(source string, dir oneway.Direction, f oneway.Frame) {
	if f.Cmd == oneway.Trigger {
		n.Trigger(source, f.CID, f.UID, f.Event)
		return
	}
	_ = n.deliver(source, dir, f)
}

// deliver 接管正文。通过路由检查后由已装配的方法记录准入与执行结果。
func (n *Node) deliver(source string, dir oneway.Direction, f oneway.Frame) error {
	reject := func(reason string, err error) error {
		f.Body.Release()
		if fn := n.opts.Failure; fn != nil {
			fn(reason)
		}
		return err
	}
	if n.State() == membership.Shut {
		return reject("shutdown", ErrNodeShutdown)
	}
	uid := f.UID
	if dir == oneway.NodeToNode {
		uid = f.Target
	}
	entry := n.Routes[f.Route]
	if entry == nil {
		return reject("route", nil)
	}
	if entry.Options.Stateful {
		if uid == 0 {
			return reject("uid", transport.ErrInvalidArgument)
		}
		// 普通有状态路由没有本地 Actor 准入，仍须检查归属。
		if !entry.IsActor() {
			owner, err := n.nodes.LocateNode(n.Inbound(), uid, n.opts.Name)
			if err != nil {
				return reject("locate", err)
			}
			if owner != n.opts.ID {
				return reject("session", transport.ErrNotFoundSession)
			}
		}
	}
	if err := n.Router.Deliver(entry, source, dir == oneway.GateToNode, f.CID, uid, f.Route, f.Seq, f.Body); err != nil {
		if fn := n.opts.Failure; fn != nil {
			fn("enqueue")
		}
		return err
	}
	return nil
}

// reply 回到原 Gate 的 CID，内部回包定向发给来源实例。
func (n *Node) reply(r actorruntime.Context, m link.Message) error {
	if r.GID() != "" {
		if n.State() == membership.Shut {
			return ErrNodeShutdown
		}
		return n.gates.Push(r.Context(), link.Target{Kind: oneway.Conn, GID: r.GID(), ID: r.CID()}, m, false, false)
	}
	return n.Deliver(r.Context(), r.NID(), r.UID(), m)
}
