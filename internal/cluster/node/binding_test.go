package node

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/entityhost"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/redis/go-redis/v9"
)

func TestBindLocalAdmission(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.Prepare(f.ctx))
	reject := func(ctx context.Context, want error) {
		t.Helper()
		if created, err := bindingsFor(n).BindLocal(ctx, 42); created || !errors.Is(err, want) || errors.Is(err, entityhost.ErrBindingUnknown) {
			t.Errorf("申请返回 %v，期望 %v", err, want)
		}
		if id, err := f.Locator.LocateNode(f.ctx, 42, f.Name); err != nil || id != "" {
			t.Errorf("不具备申请资格却写入了归属 %q，错误 %v", id, err)
		}
	}
	reject(f.ctx, ErrIllegalOperation)
	check(t, Publish(f.ctx, n))
	canceled, cancel := context.WithCancel(f.ctx)
	cancel()
	reject(canceled, context.Canceled)
	check(t, n.SetState(membership.Busy))
	reject(f.ctx, actorruntime.ErrNodeBusy)
	check(t, n.SetState(membership.Work))
	check(t, n.Close())
	reject(f.ctx, ErrNodeShutdown)
}

// 旧实例的申请晚于新主到达，后续清理也只能按旧实例 ID 条件执行。
func TestBindLocalLateOwner(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.Start(f.ctx))
	_, err := f.Locator.BindNodeIfAbsent(f.ctx, 42, f.Name, "new")
	check(t, err)
	if created, err := bindingsFor(n).BindLocal(f.ctx, 42); created || !errors.Is(err, entityhost.ErrBindingConflict) {
		t.Error("旧实例未收到归属冲突", err)
	}
	check(t, bindingsFor(n).UnbindLocal(f.ctx, 42))
	if id, err := f.Locator.LocateNode(f.ctx, 42, f.Name); err != nil || id != "new" {
		t.Fatalf("迟到清理后新主丢失，归属 %q，错误 %v", id, err)
	}
}

type bindingHook func(context.Context, redis.Cmder, redis.ProcessHook) error

func (bindingHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (bindingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h bindingHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		return h(ctx, cmd, next)
	}
}

// 相同的取消原因发生在提交前与脚本成功后，能否判定没有写入取决于调用阶段。
func TestBindLocalUnknown(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.Start(f.ctx))
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	f.db.AddHook(bindingHook(func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
		err := next(ctx, cmd)
		if err == nil && (cmd.Name() == "eval" || cmd.Name() == "evalsha") {
			cancel()
			return context.Canceled
		}
		return err
	}))
	created, err := bindingsFor(n).BindLocal(ctx, 42)
	if created || !errors.Is(err, entityhost.ErrBindingUnknown) || !errors.Is(err, context.Canceled) {
		t.Fatal("丢失应答后应保留未知结果与底层错误", err)
	}
	if id, err := f.Locator.LocateNode(f.ctx, 42, f.Name); err != nil || id != f.ID {
		t.Fatal("结果未知时不应清除可能成功的绑定", id, err)
	}
}

// 权威写已经完成，但通知尚未发送。Hang 须拒绝后续申请并等待本次提交结束。
func TestBindLocalDrain(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.Start(f.ctx))
	started, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	f.db.AddHook(bindingHook(func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
		if cmd.Name() == "publish" {
			close(started)
			<-resume
		}
		return next(ctx, cmd)
	}))
	done := make(chan error, 1)
	go func() {
		_, err := bindingsFor(n).BindLocal(f.ctx, 42)
		done <- err
	}()
	wait(t, started)
	check(t, n.Quiesce())
	if n.State() != membership.Hang {
		t.Errorf("绑定通知前提前退出，状态 %v", n.State())
	} else if _, err := bindingsFor(n).BindLocal(f.ctx, 43); !errors.Is(err, ErrNodeShutdown) {
		t.Errorf("Hang 继续接受申请，错误 %v", err)
	}
	release()
	check(t, wait(t, done))
	wait(t, n.Done())
}

func bindingsFor(n *Node) *entityhost.Host {
	return entityhost.New(n.Engine, n.opts.Locator, n.Published)
}
