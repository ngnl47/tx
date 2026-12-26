package actorruntime

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/packet"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(4 * time.Second):
		t.Fatal("等待状态转换超时")
	}
	panic("等待状态转换超时")
}

func closeEngine(n *Engine) error {
	n.Quiesce()
	return n.WaitQuiesced(context.Background())
}

func newLocal(_ *testing.T) *Engine {
	return New(Options{ID: "node", Name: "game"})
}

func startLocal(t *testing.T, n *Engine) {
	check(t, n.Open(t.Context()))
	t.Cleanup(func() { check(t, closeEngine(n)) })
}

func localKind(t *testing.T, n *Engine, name string, capacity int, fn ActorHandler) *ActorKind {
	t.Helper()
	k, err := n.RegisterActorKind(name, capacity, nil)
	check(t, err)
	check(t, k.AddMethod(1, fn))
	return k
}

func activate(t *testing.T, k *ActorKind, id int64) *Actor {
	t.Helper()
	a, fresh, err := k.Activate(t.Context(), id)
	check(t, err)
	if !fresh {
		t.Fatalf("实体 %d 未新建实例", id)
	}
	return a
}

type instanceCounts struct{ created, removed atomic.Int32 }

func (c *instanceCounts) Activated() { c.created.Add(1) }
func (c *instanceCounts) Removed()   { c.removed.Add(1) }

func TestActorActivationAndGeneration(t *testing.T) {
	n := newLocal(t)
	var counts instanceCounts
	k, err := n.RegisterActorKind("role", 1, &counts)
	check(t, err)
	check(t, k.AddMethod(1, func(Context, any) ([]byte, error) { return nil, nil }))
	startLocal(t, n)
	if _, err := k.Lookup(7); err != ErrNotFoundActor {
		t.Fatal("正常缺失", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := k.Activate(ctx, 7); err != context.Canceled {
		t.Fatal("取消后冷建", err)
	}

	var wg sync.WaitGroup
	var fresh atomic.Int32
	var handles [32]*Actor
	start := make(chan struct{})
	for i := range handles {
		wg.Go(func() {
			<-start
			a, created, err := k.Activate(t.Context(), 7)
			if err != nil {
				t.Error(err)
			}
			if created {
				fresh.Add(1)
			}
			handles[i] = a
		})
	}
	close(start)
	wg.Wait()
	old := handles[0]
	if old == nil || fresh.Load() != 1 || counts.created.Load() != 1 {
		t.Fatal("并发激活未唯一发布")
	}
	for _, a := range handles {
		if a != old {
			t.Fatal("同一实体返回不同句柄")
		}
	}
	if a, _, err := k.Activate(ctx, 7); a != nil || err != context.Canceled {
		t.Fatal("已取消的请求取得了本地实例", err)
	}
	check(t, n.SetBusy(true))
	if a, fresh, err := k.Activate(t.Context(), 7); a != old || fresh || err != nil {
		t.Fatal("Busy 未复用已有实例", err)
	}
	if _, err := k.Lookup(8); err != ErrNodeBusy {
		t.Fatal("Busy 误报实体缺失", err)
	}
	if _, _, err := k.Activate(t.Context(), 8); err != ErrNodeBusy {
		t.Fatal("Busy 允许冷建", err)
	}
	old.RequestStop()
	wait(t, old.Done())
	check(t, n.SetBusy(false))
	next := activate(t, k, 7)
	if next == old || old.RequestStop() || counts.created.Load() != 2 || counts.removed.Load() != 1 {
		t.Fatal("换代或计数错误")
	}
	if err := old.Deliver(7, packet.Message{Route: 1}); err != ErrActorNotStarted {
		t.Fatal("旧句柄仍可投递", err)
	}
	if got, err := k.Lookup(7); got != next || err != nil {
		t.Fatal("旧句柄干扰新一代", err)
	}
}

func TestActorBindingSwitch(t *testing.T) {
	n := newLocal(t)
	fn := func(Context, any) ([]byte, error) { return nil, nil }
	k := localKind(t, n, "room", 1, fn)
	other := localKind(t, n, "arena", 1, fn)
	startLocal(t, n)
	first, next, independent := activate(t, k, 1), activate(t, k, 2), activate(t, other, 1)
	if err := first.Bind(0); err != transport.ErrInvalidArgument {
		t.Fatal("非法绑定", err)
	}
	check(t, first.Bind(7))
	check(t, first.Bind(8))
	check(t, independent.Bind(7))
	check(t, next.Bind(7))
	if first.Unbind(7) {
		t.Fatal("迟到的解绑删除了新绑定")
	}
	first.RequestStop()
	wait(t, first.Done())
	if _, err := k.LookupBound(8); err != ErrNotBindActor {
		t.Fatal("退出后仍有残留绑定", err)
	}
	if a, err := k.LookupBound(7); a != next || err != nil {
		t.Fatal("旧实例退出误删新绑定", err)
	}
	if a, err := other.LookupBound(7); a != independent || err != nil {
		t.Fatal("跨类型绑定被覆盖", err)
	}
	if !next.Unbind(7) || next.Unbind(7) {
		t.Fatal("重复解绑")
	}
}

// 同一邮箱先阻塞一条单向消息，再排入一次调用。虚拟时间只在所有协程阻塞后推进。
func TestActorMailbox(t *testing.T) {
	for name, want := range map[string]error{
		"腾出空位": nil,
		"取消":   context.Canceled,
		"到期":   context.DeadlineExceeded,
		"自停":   ErrActorNotStarted,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testMailbox(t, want) })
		})
	}
}

func testMailbox(t *testing.T, want error) {
	n := newLocal(t)
	resume, finish := make(chan struct{}, 1), make(chan struct{}, 1)
	defer close(resume)
	defer close(finish)
	var seen []string
	k := localKind(t, n, "role", 1, func(c Context, input any) ([]byte, error) {
		if c.Actor().ID() == 8 {
			return []byte("other"), nil
		}
		if c.Actor().Kind() != "role" || c.Actor().ID() != 7 || c.UID() != 42 || c.Route() != 1 {
			t.Error("目标或来源错误")
		}
		if input == nil {
			if c.Seq() != 3 {
				t.Error("单向消息序号丢失")
			}
			seen = append(seen, "first")
			if err := c.Response(nil); err != nil {
				t.Error("本地单向消息不应回送", err)
			}
			<-resume
			if want == ErrActorNotStarted {
				if !c.Actor().RequestStop() {
					t.Error("满载自停失败")
				}
				<-finish
			}
			return nil, nil
		}
		seen = append(seen, input.(string))
		return []byte(input.(string)), nil
	})
	startLocal(t, n)
	a := activate(t, k, 7)
	check(t, a.Deliver(42, packet.Message{Route: 1, Seq: 3}))
	synctest.Wait()
	results := make(chan ActorResult, 5)
	done := func(r ActorResult) { results <- r }
	check(t, a.Submit(t.Context(), 42, 1, "queued", done))
	if err := a.Deliver(42, packet.Message{Route: 1}); err != ErrActorMailboxFull {
		t.Fatal("满载单向投递", err)
	}
	if err := a.Submit(t.Context(), 42, 1, "reject", done); err != ErrActorMailboxFull {
		t.Fatal("满载无期限调用", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	sent := make(chan error, 1)
	go func() { sent <- a.Submit(ctx, 42, 1, "waiting", done) }()
	synctest.Wait()
	if len(sent) != 0 || !slices.Equal(seen, []string{"first"}) {
		t.Fatal("未等待空位或同一实例并发执行")
	}
	check(t, activate(t, k, 8).Submit(t.Context(), 42, 1, "other", done))
	if got := wait(t, results); string(got.Body) != "other" {
		t.Fatal("其他实体受阻", got)
	}
	switch want {
	case context.Canceled:
		cancel()
	case context.DeadlineExceeded:
		<-ctx.Done()
	default:
		resume <- struct{}{}
	}
	if err := wait(t, sent); err != want {
		t.Fatalf("等待结果 %v，期望 %v", err, want)
	}
	if want == ErrActorNotStarted {
		if _, _, err := k.Activate(t.Context(), 7); err != ErrActorNotStarted || a.RequestStop() {
			t.Fatal("执行未完成就允许换代或重复停止", err)
		}
		select {
		case <-a.Done():
			t.Fatal("仍在执行却已退出")
		default:
		}
		finish <- struct{}{}
		wait(t, a.Done())
		if r := wait(t, results); r.State != ActorSkipped || r.Err != ErrActorNotStarted || len(results) != 0 {
			t.Fatal("未开工调用或被拒绝的等待者结算错误", r)
		}
		return
	}
	if want != nil {
		resume <- struct{}{}
	}
	synctest.Wait()
	expected := []string{"first", "queued"}
	if want == nil {
		expected = append(expected, "waiting")
	}
	if !slices.Equal(seen, expected) || len(results) != len(expected)-1 {
		t.Fatal("执行顺序或结算次数错误", seen, len(results))
	}
	for _, input := range expected[1:] {
		if r := <-results; r.State != ActorReturned || string(r.Body) != input {
			t.Fatal("完成顺序错误", r)
		}
	}
}

func TestActorPanicAndCancellation(t *testing.T) {
	n := newLocal(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	rejected := errors.New("业务拒绝")
	k := localKind(t, n, "role", 1, func(_ Context, input any) ([]byte, error) {
		switch input {
		case "panic":
			close(entered)
			<-resume
			panic("已经开工")
		case "skip":
			t.Error("取消的排队消息仍开工")
		}
		return nil, rejected
	})
	startLocal(t, n)
	a := activate(t, k, 7)
	results := make(chan ActorResult, 4)
	done := func(r ActorResult) { results <- r }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	check(t, a.Submit(ctx, 7, 1, "panic", done))
	wait(t, entered)
	check(t, a.Submit(ctx, 7, 1, "skip", done))
	cancel()
	if err := a.Submit(ctx, 7, 1, "reject", done); err != context.Canceled {
		t.Fatal("已取消仍接纳", err)
	}
	release()
	if r := wait(t, results); r.State != ActorPanicked || r.Err != ErrActorPanicked {
		t.Fatal("开工后取消掩盖了 panic", r)
	}
	if r := wait(t, results); r.State != ActorSkipped || r.Err != context.Canceled {
		t.Fatal("开工前取消", r)
	}
	check(t, a.Submit(t.Context(), 7, 1, "normal", done))
	if r := wait(t, results); r.State != ActorReturned || r.Err != rejected {
		t.Fatal("panic 后未正常返回业务错误", r)
	}
}

// 固定一条已开工和一条已排队的调用。其余提交与停止竞争，逐条检查执行与结算次数。
func TestActorConcurrentSettlement(t *testing.T) {
	type record struct {
		err               error
		runs, completions int
		state             ActorResultState
	}
	var records [66]record
	n := newLocal(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	k := localKind(t, n, "role", 8, func(_ Context, input any) ([]byte, error) {
		i := input.(int)
		records[i].runs++
		if i == 0 {
			close(entered)
			<-resume
		}
		return nil, nil
	})
	startLocal(t, n)
	a := activate(t, k, 7)
	submit := func(i int) {
		r := &records[i]
		r.err = a.Submit(t.Context(), 7, 1, i, func(result ActorResult) {
			r.completions++
			r.state = result.State
		})
	}
	submit(0)
	wait(t, entered)
	submit(1)
	var wg sync.WaitGroup
	var stops atomic.Int32
	start := make(chan struct{})
	for i := 2; i < len(records); i++ {
		wg.Go(func() { <-start; submit(i) })
	}
	for range 8 {
		wg.Go(func() {
			<-start
			if a.RequestStop() {
				stops.Add(1)
			}
		})
	}
	close(start)
	wait(t, a.stop)
	release()
	wg.Wait()
	wait(t, a.Done())
	if stops.Load() != 1 || records[0].err != nil || records[1].err != nil {
		t.Fatal("首次停止或预置消息未按约接纳")
	}
	for i, r := range records {
		if r.err != nil {
			if r.runs != 0 || r.completions != 0 || (r.err != ErrActorMailboxFull && r.err != ErrActorNotStarted) {
				t.Fatalf("拒绝 %d 结算错误 %+v", i, r)
			}
			continue
		}
		if r.completions != 1 || i == 0 && (r.runs != 1 || r.state != ActorReturned) || i > 0 && (r.runs != 0 || r.state != ActorSkipped) {
			t.Fatalf("接纳 %d 结算错误 %+v", i, r)
		}
	}
}
