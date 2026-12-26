package gate

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/redis/go-redis/v9"
)

type intercept func(redis.ProcessHook) redis.ProcessHook

func (f intercept) DialHook(next redis.DialHook) redis.DialHook { return next }
func (f intercept) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (f intercept) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return f(next) }

// 首次写入已经到达 Redis，但响应尚未返回。替换连接必须能摘除原连接，
// 迟到的失败不能撤销新绑定。没有替换时，清理则必须最终完成。
func TestGateBindInterrupted(t *testing.T) {
	for _, mode := range []string{"replace", "disconnect", "close"} {
		t.Run(mode, func(t *testing.T) {
			f := setup(t)
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			var blocked atomic.Bool
			f.db.AddHook(intercept(func(next redis.ProcessHook) redis.ProcessHook {
				return func(ctx context.Context, cmd redis.Cmder) error {
					err := next(ctx, cmd)
					if err == nil && cmd.Name() == "set" && blocked.CompareAndSwap(false, true) {
						close(entered)
						<-resume
						return context.DeadlineExceeded
					}
					return err
				}
			}))
			f.start(t)
			defer release()
			_, first := f.dial(t, nil)
			bind := func(cid int64) <-chan error {
				ch := make(chan error, 1)
				go func() { ch <- f.down.BindGate(f.ctx, f.ID, cid, 42) }()
				return ch
			}
			a := bind(first.ID())
			wait(t, entered)
			f.owner(t, 42, f.ID)
			if mode == "replace" {
				_, second := f.dial(t, nil)
				b := bind(second.ID())
				wait(t, first.Done())
				if second.UID() != 42 {
					t.Fatal("旧写入阻塞了本地替换")
				}
				release()
				if err := wait(t, a); !errors.Is(err, transport.ErrUnknownError) {
					t.Fatal(err)
				}
				check(t, wait(t, b))
				f.owner(t, 42, f.ID)
				if online, err := f.down.IsOnline(f.ctx, link.Target{Kind: oneway.User, ID: 42}); err != nil || !online {
					t.Fatal(online, err)
				}
			} else if mode == "close" {
				done := make(chan error, 1)
				go func() { done <- f.g.Close() }()
				wait(t, first.Done())
				check(t, f.Locator.BindGate(f.ctx, 42, "new"))
				select {
				case err := <-done:
					t.Fatal("绑定仍在等待 Redis 回执，Gate 已退出", err)
				default:
				}
				release()
				if err := wait(t, a); err == nil {
					t.Fatal("已失效的绑定返回成功")
				}
				check(t, wait(t, done))
				f.owner(t, 42, "new")
			} else {
				done := make(chan error, 1)
				go func() { done <- f.g.Disconnect(first.ID()) }()
				check(t, wait(t, done))
				if f.g.ConnectionCount() != 0 {
					t.Fatal("本地断开等待了定位操作")
				}
				release()
				if err := wait(t, a); err == nil {
					t.Fatal("已断开仍绑定成功")
				}
				check(t, f.g.Close())
				f.owner(t, 42, "")
			}
		})
	}
}

func TestGateBindingLifetime(t *testing.T) {
	f := setup(t)
	f.start(t)
	_, c := f.dial(t, nil)
	a, err := f.g.RetainUserBinding(42)
	check(t, err)
	check(t, f.down.BindGate(f.ctx, f.ID, c.ID(), 42))
	check(t, f.down.BindGate(f.ctx, f.ID, c.ID(), 298))
	f.owner(t, 42, f.ID)
	f.owner(t, 298, f.ID)
	check(t, f.g.Disconnect(c.ID()))
	f.g.tasks.Wait()
	f.owner(t, 298, "")
	// 解绑失败后，重试不能扣减在此期间新取得的资格。
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	if err := a(ctx); err == nil {
		t.Fatal("取消时虚报解绑成功")
	}
	b, err := f.g.RetainUserBinding(42)
	check(t, err)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := a(f.ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	f.owner(t, 42, f.ID)
	_, c = f.dial(t, nil)
	check(t, f.down.BindGate(f.ctx, f.ID, c.ID(), 42))
	check(t, b(f.ctx))
	f.owner(t, 42, f.ID)
	check(t, f.Locator.BindGate(f.ctx, 42, "new"))
	check(t, f.g.Close())
	check(t, b(ctx))
	f.owner(t, 42, "new")
}

// 同一 UID 的新绑定须等条件删除结束。相同分片的其他 UID 不受网络等待影响。
func TestGateReleaseDuringBind(t *testing.T) {
	f := setup(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	var blocked atomic.Bool
	f.db.AddHook(intercept(func(next redis.ProcessHook) redis.ProcessHook {
		return func(ctx context.Context, cmd redis.Cmder) error {
			if cmd.Name() == "evalsha" && blocked.CompareAndSwap(false, true) {
				close(entered)
				<-resume
			}
			return next(ctx, cmd)
		}
	}))
	f.start(t)
	defer release()
	_, c := f.dial(t, nil)
	old, err := f.g.RetainUserBinding(42)
	check(t, err)
	check(t, f.Locator.BindGate(f.ctx, 42, f.ID))
	done := make(chan error, 1)
	go func() { done <- old(f.ctx) }()
	wait(t, entered)
	other, err := f.g.RetainUserBinding(298)
	check(t, err)
	bound := make(chan error, 1)
	go func() { bound <- f.down.BindGate(f.ctx, f.ID, c.ID(), 42) }()
	for c.UID() != 42 {
		select {
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if len(bound) != 0 {
		t.Fatal("旧解绑未结束就返回了新绑定")
	}
	release()
	check(t, wait(t, done))
	check(t, wait(t, bound))
	f.owner(t, 42, f.ID)
	check(t, other(f.ctx))
}
