package node

import (
	"context"
	"sync"
	"testing"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/modules/txn"
)

type drainProcedure func(*txn.Tx) error

func (drainProcedure) Locks(context.Context) (txn.Lockeys, error) { return nil, nil }
func (p drainProcedure) Process(tx *txn.Tx) error                 { return p(tx) }

// 已开工的根事务可以继续嵌套和执行同步提交后过程，尚未开工的邮箱消息只做结算。
func TestNodeActorProcedureDrain(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	exec := txn.NewRuntime()
	entered, closing := make(chan struct{}), make(chan struct{})
	following, resume, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	next := sync.OnceFunc(func() { close(resume) })
	release := sync.OnceFunc(func() { close(finish) })
	defer next()
	defer release()

	after := drainProcedure(func(*txn.Tx) error {
		close(following)
		<-finish
		return nil
	})
	nested := drainProcedure(func(tx *txn.Tx) error { return tx.CallAfterCommit(after) })
	root := drainProcedure(func(tx *txn.Tx) error {
		close(entered)
		<-resume
		return tx.Call(nested)
	})
	kind := localKind(t, n, "role", 1, func(c actorruntime.Context, _ any) ([]byte, error) {
		return nil, exec.Call(c.Context(), root)
	})
	check(t, n.OnClose(func() { close(closing) }))
	check(t, n.Start(f.ctx))
	_, err := bindingsFor(n).BindLocal(f.ctx, 42)
	check(t, err)
	a := activate(t, kind, 42)
	results := make(chan actorruntime.ActorResult, 2)
	submit := func() error {
		return a.Submit(f.ctx, 42, 1, nil, func(r actorruntime.ActorResult) { results <- r })
	}
	check(t, submit())
	wait(t, entered)
	check(t, submit())
	check(t, n.Quiesce())
	wait(t, closing)
	if err := submit(); err != actorruntime.ErrActorNotStarted {
		t.Fatal("进入 Hang 后新请求未按停止语义拒绝", err)
	}
	next()
	wait(t, following)
	if n.State() != membership.Hang {
		t.Fatal("同步提交后过程结束前已退出", n.State())
	}
	select {
	case <-results:
		t.Fatal("同步提交后过程未完成就返回结果")
	default:
	}
	release()
	if r := wait(t, results); r.State != actorruntime.ActorReturned || r.Err != nil {
		t.Fatal("已开工请求未正常结束", r)
	}
	if r := wait(t, results); r.State != actorruntime.ActorSkipped || r.Err != actorruntime.ErrActorNotStarted {
		t.Fatal("未开工请求未按停止语义结算", r)
	}
	wait(t, a.Done())
	wait(t, n.Done())
	check(t, n.Close())
	check(t, exec.Drain(f.ctx))
}
