package link

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/modules/rpc"
)

// OneWay 持有一个实例的单向通道。只有实际接入方准备监听，
// 仅发定向 Tell 的实例首次使用时才订阅成员，不借用实体定位。
type OneWay struct {
	directory *membership.Handle
	opts      Options
	tells     atomic.Pointer[Nodes]
	mu        sync.Mutex
	closed    bool
	up        *Nodes
	down      *Gates
	close     func() error
}

func NewOneWay(r *membership.Handle, opts Options) *OneWay {
	w := &OneWay{directory: r, opts: opts}
	w.close = sync.OnceValue(w.shutdown)
	return w
}

// PrepareGate 在玩家接入前取得上行及事件发送器。接入方负责公布、启动和关闭返回的监听。
func (w *OneWay) PrepareGate(ctx context.Context, l *locator.Locator, addr string, failure func(string), receive func(string, oneway.Direction, oneway.Frame)) (*Nodes, *oneway.Server, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.up != nil || w.down != nil {
		return nil, nil, transport.ErrInvalidArgument
	}
	o := w.opts
	o.Direction, o.OnFailure = oneway.GateToNode, failure
	up, err := OpenNodes(ctx, w.directory, l, o)
	if err != nil {
		return nil, nil, err
	}
	input, err := oneway.Prepare(addr, o.ID, oneway.GateReceiver, o.Codec, receive)
	if err != nil {
		return nil, nil, errors.Join(err, up.Close())
	}
	input.OnFailure = failure
	w.up = up
	return up, input, nil
}

// PrepareNode 由本地路由的所有者登记接收入口。定向发送与路由回包共用同一方向的发送器。
func (w *OneWay) PrepareNode(ctx context.Context, l *locator.Locator, client rpc.Client, addr string, receive func(string, oneway.Direction, oneway.Frame)) (*Nodes, *Gates, *oneway.Server, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.up != nil || w.down != nil || w.tells.Load() != nil {
		return nil, nil, nil, transport.ErrInvalidArgument
	}
	o := w.opts
	o.Direction = oneway.NodeToNode
	nodes, err := OpenNodes(ctx, w.directory, l, o)
	if err != nil {
		return nil, nil, nil, err
	}
	o.Direction = oneway.NodeToGate
	gates, err := OpenGates(ctx, w.directory, l, o, client)
	if err != nil {
		return nil, nil, nil, errors.Join(err, nodes.Close())
	}
	input, err := oneway.Prepare(addr, o.ID, oneway.NodeReceiver, o.Codec, receive)
	if err != nil {
		return nil, nil, nil, errors.Join(err, gates.Close(), nodes.Close())
	}
	input.OnFailure = o.OnFailure
	w.down = gates
	w.tells.Store(nodes)
	return nodes, gates, input, nil
}

// direct 与退役串行。冷建失败不保留半成品，后续独立调用可重新取得有效目录。
func (w *OneWay) direct(ctx context.Context) (*Nodes, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, net.ErrClosed
	}
	if nodes := w.tells.Load(); nodes != nil {
		return nodes, nil
	}
	o := w.opts
	o.Direction = oneway.NodeToNode
	nodes := new(Nodes)
	if err := nodes.open(ctx, "node", w.directory, nil, o, nil); err != nil {
		return nil, err
	}
	w.tells.Store(nodes)
	return nodes, nil
}

// Tell 只接受确定的远端实例，定位与重试决策留给调用方。
func (w *OneWay) Tell(ctx context.Context, id string, uid int64, m Message) error {
	if id == "" || id == w.opts.ID {
		return ErrIllegalRequest
	}
	nodes := w.tells.Load()
	if nodes == nil {
		var err error
		nodes, err = w.direct(ctx)
		if err != nil {
			if w.opts.OnFailure != nil {
				w.opts.OnFailure("send_rejected")
			}
			return err
		}
	}
	return nodes.Tell(ctx, id, uid, m.Route, m.Seq, buffer.Wrap(m.Data))
}

// ReleaseGate 在下行监听关闭、断开事件提交完毕后归还本次上行发送器。
// 其余出站能力仍归实例所有，接入端口冲突解除后可重新准备。
func (w *OneWay) ReleaseGate() error {
	w.mu.Lock()
	up := w.up
	w.up = nil
	w.mu.Unlock()
	return up.Close()
}

// Close 只在接入方停止产生新消息后调用。已借出的发送句柄随发送器一起退役。
func (w *OneWay) Close() error { return w.close() }

func (w *OneWay) shutdown() error {
	w.mu.Lock()
	w.closed = true
	up, down := w.up, w.down
	w.mu.Unlock()
	var err error
	if up != nil {
		err = up.Close()
	}
	if down != nil {
		err = errors.Join(err, down.Close())
	}
	if nodes := w.tells.Load(); nodes != nil {
		err = errors.Join(err, nodes.Close())
	}
	return err
}
