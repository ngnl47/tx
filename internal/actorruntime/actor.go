package actorruntime

import (
	"context"
	"log/slog"
	"sync"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/log"
)

// Actor 表示本实例一次激活。句柄可脱离当前请求持有，不跟随同 ID 的后继。
type Actor struct {
	kind    *ActorKind
	id      int64
	mailbox chan *request
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
	writers sync.RWMutex
	members map[int64]struct{} // 仅显式绑定时分配，由 Kind 锁保护
}

// ID 返回目标实体 ID。玩家 UID 由消息单独携带。
func (a *Actor) ID() int64 { return a.id }

// Kind 返回启动前登记的类型名。
func (a *Actor) Kind() string { return a.kind.name }

// RequestStop 只发出本代停止信号，首次返回 true。允许在本 Actor 内调用，不占用邮箱。
func (a *Actor) RequestStop() (first bool) {
	a.once.Do(func() {
		close(a.stop)
		first = true
	})
	return
}

// Done 在本代完成执行、丢弃结算并归还执行计数后关闭。当前 Handler 不可等待自己退出。
func (a *Actor) Done() <-chan struct{} { return a.done }

func (a *Actor) stopped() bool {
	select {
	case <-a.stop:
		return true
	default:
		return false
	}
}

func (a *Actor) active() bool { return !a.stopped() && a.kind.runtime.checkAdmission(true) == nil }

// send 成功写入即交出所有权。停止和取消与写入重叠时，不能在成功后改判拒绝。
// 单向消息只尝试一次。独立调用仅在已有操作期限内等待空位。
func (a *Actor) send(c *request, wait bool) error {
	a.writers.RLock()
	defer a.writers.RUnlock()
	if !a.active() {
		return ErrActorNotStarted
	}
	ctx := c.Context()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case a.mailbox <- c:
		return nil
	default:
	}
	if !wait {
		return ErrActorMailboxFull
	}
	if _, ok := ctx.Deadline(); !ok {
		return ErrActorMailboxFull
	}
	select {
	case a.mailbox <- c:
		return nil
	case <-a.stop:
		return ErrActorNotStarted
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatch 独占执行和清队。通过开工检查后允许收尾，停止不打断已开始的处理。
func (a *Actor) dispatch() {
	a.debugLifecycle("ready")
	for !a.stopped() {
		select {
		case <-a.stop:
		case c := <-a.mailbox:
			a.consume(c, a.active())
		}
	}
	// stop 已唤醒等待者。等最后一位在途写者离开后才封闭邮箱，不在锁内执行回调。
	a.writers.Lock()
	close(a.mailbox)
	a.writers.Unlock()
	for c := range a.mailbox {
		a.consume(c, false)
	}
	// 外部可以长期持有旧句柄，退出后无需继续保留邮箱槽位。
	a.mailbox = nil
	a.debugLifecycle("unloaded")
	a.retire()
}

// debugLifecycle 在实例表锁外记录本代消费的起止。实际移除以 Done 为准。
func (a *Actor) debugLifecycle(state string) {
	if logger := log.Default(); logger.Enabled(context.Background(), slog.LevelDebug) {
		logger.Debug("Actor 实例状态", "kind", a.kind.name, "id", a.id, "state", state)
	}
}

func (a *Actor) consume(r *request, start bool) {
	r.actor = a
	// 交接成功后，原入口的退出回调不再负责本次请求。
	r.Cancel()
	if r.event != 0 {
		if start {
			r.invoke(a.kind.events[r.event])
		}
	} else {
		r.runActor(start)
	}
	r.finish()
}

// ActorResultState 区分未开工、正常返回（含业务错误）和处理期间 panic。
type ActorResultState uint8

const (
	ActorSkipped ActorResultState = iota
	ActorReturned
	ActorPanicked
)

// ActorResult 只表示本地执行结果，不确认网络送达或事务提交。
type ActorResult struct {
	State ActorResultState
	Body  []byte
	Err   error
}

// Submit 将独占载荷和完成出口交给本代。提交失败不调用 complete，成功后由消费者调用一次。
// 仅带期限的调用可等待空位，期限由发起方提供。complete 必须能在等待者离开后立即返回。
func (a *Actor) Submit(ctx context.Context, uid int64, route int32, input any, complete func(ActorResult)) error {
	if complete == nil {
		return transport.ErrInvalidArgument
	}
	m := a.kind.methods[route]
	if m == nil {
		return ErrUnregisterRoute
	}
	n := a.kind.runtime
	r := n.request()
	r.ctx, r.nid, r.uid, r.route = n.bindContext(ctx), n.opts.ID, uid, route
	r.method, r.input, r.complete = m, input, complete
	if err := a.send(r, true); err != nil {
		r.release()
		return err
	}
	return nil
}

// Deliver 向本代投递本地单向消息，不等待空位或业务结果。
func (a *Actor) Deliver(uid int64, m packet.Message) error {
	method := a.kind.methods[m.Route]
	if method == nil {
		return ErrUnregisterRoute
	}
	n := a.kind.runtime
	r := n.request()
	r.nid, r.uid, r.seq, r.route = n.opts.ID, uid, m.Seq, m.Route
	r.method, r.data = method, m.Data
	if err := a.send(r, false); err != nil {
		r.release()
		return err
	}
	return nil
}

// runActor 将 panic 与已返回的业务错误分开。执行后只使用事先取出的完成出口。
func (r *request) runActor(start bool) {
	var (
		result   ActorResult
		complete = r.complete
	)
	switch {
	case !start:
		result.Err = ErrActorNotStarted
	case r.ctx.Err() != nil:
		result.Err = r.ctx.Err()
	default:
		result = r.execute()
	}
	if complete != nil {
		defer recoverCallback(r.ctx)
		complete(result)
	} else if result.State == ActorSkipped && r.method.discard != nil {
		r.invoke(r.method.discard)
	}
}

func (r *request) execute() (out ActorResult) {
	out.State, out.Err = ActorPanicked, ErrActorPanicked
	defer recoverCallback(r.ctx)
	out.Body, out.Err = r.method.handle(r, r.input)
	out.State = ActorReturned
	return
}
