package actorruntime

import (
	"context"
	"runtime/debug"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/buffer"
	"github.com/ngnl47/tx/internal/transport/packet"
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
	Event() transport.Event
	Actor() *Actor
	Next() error
	Parse(any) error
	Reply(packet.Message) error
	Response([]byte) error
	Defer(func(), ...bool)
	Cancel()
}

// frame 是接收端独占的传输帧。直接调用的 input 由提交者交出，不参与帧回收。
type request struct {
	runtime    *Engine
	ctx        context.Context
	gid, nid   string
	cid, uid   int64
	seq, route int32
	event      transport.Event
	actor      *Actor
	entry      *routeEntry
	method     *actorMethod
	frame      *buffer.Buffer
	data       []byte
	input      any
	complete   func(ActorResult)
	deferred   []func()
}

func (n *Engine) request() *request {
	r := n.pool.Get().(*request)
	r.ctx = n.inbound
	return r
}

func (r *request) Context() context.Context { return r.ctx }
func (r *request) SetValue(k, v any)        { r.ctx = context.WithValue(r.ctx, k, v) }
func (r *request) GID() string              { return r.gid }
func (r *request) NID() string              { return r.nid }
func (r *request) LocalID() string          { return r.runtime.opts.ID }
func (r *request) CID() int64               { return r.cid }
func (r *request) UID() int64               { return r.uid }
func (r *request) Seq() int32               { return r.seq }
func (r *request) Route() int32             { return r.route }
func (r *request) Event() transport.Event   { return r.event }
func (r *request) Actor() *Actor            { return r.actor }

// Parse 只解码传输或直连字节。Unary 已解包的参数直接由共享方法接收。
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
	if r.runtime.opts.Unmarshal == nil {
		return ErrIllegalOperation
	}
	return r.runtime.opts.Unmarshal(data, v)
}

// Next 只查已激活的本代。失败仍持有请求，可以反馈错误并收尾。
// 成功之后消费者可能已经归还或复用了 r，原栈只改写自己的持有记录。
func (r *request) Next() error {
	if r.actor != nil || r.runtime.router == nil || r.runtime.router.current != r {
		return ErrIllegalOperation
	}
	n := r.runtime.router
	if r.event != 0 {
		n.broadcastEvent(r)
		return nil
	}
	if err := r.admit(); err != nil {
		return err
	}
	n.current = nil
	return nil
}

// admit 是两条入口唯一的实例查找与邮箱交接点。成功后消费者独占请求。
func (r *request) admit() error {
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
	return a.send(r, false)
}

// forward 在单向读者或混合 Router 上执行，持有记录只属于当前栈。
// 交出后即使邮箱已归还并复用请求，也不能再访问它。
func (r *request) forward(entry *Admission) {
	owned := true
	defer func() {
		if owned {
			r.finish()
		}
	}()
	defer recoverCallback(r.ctx)
	if entry.Enter(r) != nil {
		return
	}
	if err := r.admit(); err != nil {
		if entry.Reject != nil {
			entry.Reject(r, err)
		}
		return
	}
	owned = false
}

// Reply 的本地消息无需回送。网络响应由实际接入方处理。
func (r *request) Reply(m packet.Message) error {
	if r.gid == "" && r.nid == r.LocalID() {
		return nil
	}
	router := r.runtime.router
	if router == nil || r.gid == "" && r.nid == "" {
		return ErrIllegalOperation
	}
	return router.reply(r, m)
}

func (r *request) Response(data []byte) error {
	return r.Reply(packet.Message{Route: r.route, Seq: r.seq, Data: data})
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
	if router := r.runtime.router; router != nil && r.event == 0 && router.post != nil {
		r.invoke(router.post)
	}
	r.release()
}

func (r *request) release() {
	if r.frame != nil {
		r.frame.Release()
	}
	r.Cancel()
	*r = request{runtime: r.runtime, deferred: r.deferred}
	r.runtime.pool.Put(r)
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
		log.ErrorContext(ctx, "Actor 回调异常", "panic", v, "stack", string(debug.Stack()))
	}
}
