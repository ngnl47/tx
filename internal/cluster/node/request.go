package node

import (
	"context"
	"runtime/debug"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/log"
)

// Context 只在本次回调内有效。Next 成功交出消息后，原入口不得继续访问它。
// Actor 句柄可以单独持有。来源由实际连接或本地入口决定，不从业务正文读取。
type Context interface {
	Context() context.Context
	SetValue(key, value any)
	GID() string
	NID() string
	LocalID() string
	CID() int64
	UID() int64
	Seq() int32
	Route() int32
	Event() drpc.Event
	Actor() *Actor
	Next() error
	Parse(any) error
	Reply(link.Message) error
	Response([]byte) error
	Defer(func(), ...bool)
	Cancel()
}

// frame 是接收端独占的传输帧。直接调用的 input 由提交者交出，不参与帧回收。
type request struct {
	node       *Node
	ctx        context.Context
	gid, nid   string
	cid, uid   int64
	seq, route int32
	event      drpc.Event
	actor      *Actor
	entry      *routeEntry
	method     *actorMethod
	frame      *buffer.Buffer
	data       []byte
	input      any
	complete   func(ActorResult)
	deferred   []func()
}

func (n *Node) request() *request {
	r := n.pool.Get().(*request)
	r.ctx = context.Background()
	return r
}

func (r *request) Context() context.Context { return r.ctx }
func (r *request) SetValue(k, v any)        { r.ctx = context.WithValue(r.ctx, k, v) }
func (r *request) GID() string              { return r.gid }
func (r *request) NID() string              { return r.nid }
func (r *request) LocalID() string          { return r.node.opts.ID }
func (r *request) CID() int64               { return r.cid }
func (r *request) UID() int64               { return r.uid }
func (r *request) Seq() int32               { return r.seq }
func (r *request) Route() int32             { return r.route }
func (r *request) Event() drpc.Event        { return r.event }
func (r *request) Actor() *Actor            { return r.actor }

// Parse 只解码传输或直连字节。Mesh 已解包的参数直接由共享方法接收。
func (r *request) Parse(v any) error {
	data := r.data
	if r.input != nil {
		var ok bool
		if data, ok = r.input.([]byte); !ok {
			return ErrIllegalOperation
		}
	}
	if len(data) == 0 {
		return nil
	}
	if r.node.opts.Unmarshal == nil {
		return ErrIllegalOperation
	}
	return r.node.opts.Unmarshal(data, v)
}

// Next 只查已激活的本代。失败仍持有请求，可以反馈错误并收尾。
// 成功之后消费者可能已经归还或复用了 r，原栈只改写自己的持有记录。
func (r *request) Next() error {
	if r.actor != nil || r.node.current != r {
		return ErrIllegalOperation
	}
	n := r.node
	if r.event != 0 {
		n.broadcastEvent(r)
		return nil
	}
	m := r.method
	if m == nil || r.uid <= 0 {
		return ErrInvalidRoutes
	}
	var a *Actor
	var err error
	if m.bound {
		a, err = m.kind.LookupBound(r.uid)
	} else {
		a, err = m.kind.Lookup(r.uid)
	}
	if err != nil {
		return err
	}
	if err = a.send(r, false); err != nil {
		return err
	}
	n.current = nil
	return nil
}

// Reply 回到原 Gate 的 CID。内部回包定向发给来源 Node，本地投递不自我回送。
func (r *request) Reply(m link.Message) error {
	switch {
	case r.gid != "":
		if r.node.State() == drpc.Shut {
			return ErrNodeShutdown
		}
		return r.node.gates.Push(r.ctx, link.Target{Kind: drpc.Conn, GID: r.gid, ID: r.cid}, m, false, false)
	case r.nid == "":
		return ErrIllegalOperation
	case r.nid == r.node.opts.ID:
		return nil
	default:
		return r.node.Deliver(r.ctx, r.nid, r.uid, m)
	}
}

func (r *request) Response(data []byte) error {
	return r.Reply(link.Message{Route: r.route, Seq: r.seq, Data: data})
}

// Defer 默认后登记先执行。指定 bottom 时放到已有回调之后。
func (r *request) Defer(fn func(), bottom ...bool) {
	r.deferred = append(r.deferred, fn)
	if len(bottom) > 0 && bottom[0] {
		copy(r.deferred[1:], r.deferred)
		r.deferred[0] = fn
	}
}

func (r *request) Cancel() {
	clear(r.deferred)
	r.deferred = r.deferred[:0]
}

func (r *request) finish() {
	for len(r.deferred) > 0 {
		i := len(r.deferred) - 1
		fn := r.deferred[i]
		r.deferred[i] = nil
		r.deferred = r.deferred[:i]
		safeCall(r.ctx, fn)
	}
	if fn := r.node.opts.PostRoute; r.event == 0 && fn != nil {
		r.invoke(fn)
	}
	r.release()
}

func (r *request) release() {
	if r.frame != nil {
		r.frame.Release()
	}
	r.Cancel()
	*r = request{node: r.node, deferred: r.deferred}
	r.node.pool.Put(r)
}

func (r *request) invoke(fn RouteHandler) {
	defer recoverCallback(r.ctx)
	fn(r)
}

func safeCall(ctx context.Context, fn func()) {
	defer recoverCallback(ctx)
	fn()
}

func recoverCallback(ctx context.Context) {
	if v := recover(); v != nil {
		log.ErrorContext(ctx, "Node 回调异常", "panic", v, "stack", string(debug.Stack()))
	}
}
