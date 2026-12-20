package node

import (
	"context"
	"sync"
	"testing"

	"github.com/ngnl47/tx/internal/transport/drpc"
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
	kind := localKind(t, n, "role", 1, func(c Context, _ any) ([]byte, error) {
		return nil, exec.Call(c.Context(), root)
	})
	check(t, n.OnClose(func() { close(closing) }))
	check(t, n.Start(f.ctx))
	check(t, n.Nodes().BindNode(f.ctx, 42, f.Name, f.ID))
	a := activate(t, kind, 42)
	results := make(chan ActorResult, 2)
	submit := func() error {
		return a.Submit(f.ctx, 42, 1, nil, func(r ActorResult) { results <- r })
	}
	check(t, submit())
	wait(t, entered)
	check(t, submit())
	check(t, n.Quiesce())
	check(t, n.ReleaseNodeBindings())
	wait(t, closing)
	if err := submit(); err != ErrActorNotStarted {
		t.Fatal("进入 Hang 后新请求未按停止语义拒绝", err)
	}
	next()
	wait(t, following)
	if n.State() != drpc.Hang {
		t.Fatal("同步提交后过程结束前已退出", n.State())
	}
	select {
	case <-results:
		t.Fatal("同步提交后过程未完成就返回结果")
	default:
	}
	release()
	if r := wait(t, results); r.State != ActorReturned || r.Err != nil {
		t.Fatal("已开工请求未正常结束", r)
	}
	if r := wait(t, results); r.State != ActorSkipped || r.Err != ErrActorNotStarted {
		t.Fatal("未开工请求未按停止语义结算", r)
	}
	wait(t, a.Done())
	wait(t, n.done)
	check(t, n.Close())
	check(t, exec.Drain(f.ctx))
}

// 依次让绑定、关闭钩子和原生任务交还退出计数。绑定释放后，钩子仍可登记收尾任务。
func TestNodeReleaseBindingsWaitsForCleanup(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	closing, resume := make(chan struct{}), make(chan struct{})
	running, finish := make(chan struct{}), make(chan struct{})
	next := sync.OnceFunc(func() { close(resume) })
	release := sync.OnceFunc(func() { close(finish) })
	defer next()
	defer release()
	registered := make(chan error, 1)
	check(t, n.OnClose(func() {
		close(closing)
		<-resume
		registered <- n.Task(func() { close(running); <-finish })
	}))
	check(t, n.Start(f.ctx))
	check(t, n.Nodes().BindNode(f.ctx, 42, f.Name, f.ID))
	if err := n.ReleaseNodeBindings(); err != ErrIllegalOperation {
		t.Fatal("运行中的节点应拒绝解除绑定等待", err)
	}
	check(t, n.Quiesce())
	wait(t, closing)
	closed := make(chan error, 1)
	go func() { closed <- n.Close() }()
	check(t, n.ReleaseNodeBindings())
	check(t, n.ReleaseNodeBindings())
	if n.State() != drpc.Hang {
		t.Fatal("释放绑定后应继续等待关闭钩子", n.State())
	}
	next()
	check(t, wait(t, registered))
	wait(t, running)
	if n.State() != drpc.Hang {
		t.Fatal("原生任务未完成就退出", n.State())
	}
	release()
	check(t, wait(t, closed))
	owner, err := f.Locator.LocateNode(f.ctx, 42, f.Name)
	check(t, err)
	if n.State() != drpc.Shut || owner != f.ID {
		t.Fatal("节点未完成关闭或提前删除了远端归属", n.State(), owner)
	}
}
