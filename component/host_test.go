package component

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
)

func TestHostValidatesAllBeforeStartingAnyComponent(t *testing.T) {
	wantErr := errors.New("invalid config")
	events := make([]string, 0, 2)
	entries := []Registration{
		{ID: "redis", Owner: &hostTestComponent{id: "redis", events: &events}},
		{ID: "fusion", Owner: &hostTestComponent{id: "fusion", events: &events, validateErr: wantErr}},
	}
	host := NewHost(nil, entries, time.Second)

	err := host.Start(t.Context())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Start error = %v, want %v", err, wantErr)
	}
	if len(events) != 0 {
		t.Fatalf("events = %v, want no component started", events)
	}
}

func TestHostRollsBackFailedStartInReverseOrder(t *testing.T) {
	wantErr := errors.New("procedure start failed")
	events := make([]string, 0, 6)
	root := lifecycle.NewWaitGroupContext(context.Background())
	t.Cleanup(func() {
		root.Cancel()
		root.WaitDoneAndWaitGroupWait()
	})
	entries := []Registration{
		{ID: "redis", Owner: &hostTestComponent{id: "redis", events: &events}},
		{ID: "fusion", Owner: &hostTestComponent{id: "fusion", events: &events}},
		{ID: "procedure", Owner: &hostTestComponent{id: "procedure", events: &events, startErr: wantErr}},
	}

	err := NewHost(root, entries, time.Second).Start(t.Context())
	if root.Canceled() {
		t.Fatal("回滚取消了宿主借用的根生命周期")
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("Start error = %v, want %v", err, wantErr)
	}
	want := []string{
		"start:redis", "start:fusion", "start:procedure",
		"stop:procedure", "stop:fusion", "stop:redis",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestHostStopsOwnedTasksBeforeDependencies(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	t.Cleanup(func() {
		root.Cancel()
		root.WaitDoneAndWaitGroupWait()
	})
	owner := &ownedTaskComponent{exited: make(chan struct{})}
	entries := []Registration{
		{ID: "owner", Owner: owner},
		{ID: "failure", Owner: &hostTestComponent{id: "failure", events: &[]string{}, startErr: errors.New("failed")}},
	}

	if err := NewHost(root, entries, time.Second).Start(t.Context()); err == nil {
		t.Fatal("Start error = nil, want failure")
	}
	if !owner.stopObservedExit {
		t.Fatal("Stop ran before owned task exited")
	}
}

func TestHostDrainsAndStopsInReverseOrder(t *testing.T) {
	events := make([]string, 0, 9)
	root := lifecycle.NewWaitGroupContext(context.Background())
	t.Cleanup(func() {
		root.Cancel()
		root.WaitDoneAndWaitGroupWait()
	})
	entries := []Registration{
		{ID: "redis", Owner: &hostTestComponent{id: "redis", events: &events}},
		{ID: "fusion", Owner: &hostTestComponent{id: "fusion", events: &events}},
		{ID: "procedure", Owner: &hostTestComponent{id: "procedure", events: &events}},
	}
	host := NewHost(root, entries, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := host.Drain(context.Background()); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if err := host.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	want := []string{
		"start:redis", "start:fusion", "start:procedure",
		"drain:procedure", "drain:fusion", "drain:redis",
		"stop:procedure", "stop:fusion", "stop:redis",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestHostConcurrentStopSharesResult(t *testing.T) {
	wantErr := errors.New("stop failed")
	root := lifecycle.NewWaitGroupContext(context.Background())
	t.Cleanup(func() {
		root.Cancel()
		root.WaitDoneAndWaitGroupWait()
	})
	current := &hostTestComponent{id: "only", events: &[]string{}, stopErr: wantErr}
	host := NewHost(root, []Registration{{ID: "only", Owner: current}}, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	const callers = 8
	results := make(chan error, callers)
	var ready sync.WaitGroup
	ready.Add(callers)
	for range callers {
		go func() {
			ready.Done()
			results <- host.Stop(context.Background())
		}()
	}
	ready.Wait()
	for range callers {
		if err := <-results; !errors.Is(err, wantErr) {
			t.Fatalf("Stop error = %v, want %v", err, wantErr)
		}
	}
	if current.stopCalls != 1 {
		t.Fatalf("Stop calls = %d, want 1", current.stopCalls)
	}
}

func TestHostDrainRetriesFailedComponentBeforeItsDependencies(t *testing.T) {
	events := []string{}
	wantErr := errors.New("flush unavailable")
	fusion := &hostTestComponent{id: "fusion", events: &events, drainErr: wantErr}
	host := NewHost(nil, []Registration{
		{ID: "redis", Owner: &hostTestComponent{id: "redis", events: &events}}, {ID: "fusion", Owner: fusion},
		{ID: "procedure", Owner: &hostTestComponent{id: "procedure", events: &events}},
	}, time.Second)
	t.Cleanup(func() { _ = host.Stop(context.Background()) })
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.Drain(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("Drain = %v", err)
	}
	fusion.drainErr = nil
	if err := host.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:redis", "start:fusion", "start:procedure", "drain:procedure", "drain:fusion", "drain:fusion", "drain:redis"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestHostRejectsStartAfterStop(t *testing.T) {
	host := NewHost(nil, []Registration{
		{ID: "only", Owner: &hostTestComponent{id: "only", events: &[]string{}}},
	}, time.Second)
	if err := host.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := host.Start(t.Context()); !errors.Is(err, ErrHostStopped) {
		t.Fatalf("Start after Stop error = %v, want %v", err, ErrHostStopped)
	}
}

type hostTestComponent struct {
	id          ID
	events      *[]string
	validateErr error
	startErr    error
	drainErr    error
	stopErr     error

	stopCalls int
}

func (component *hostTestComponent) Validate() error {
	return component.validateErr
}

func (component *hostTestComponent) Start(Context) error {
	*component.events = append(*component.events, "start:"+string(component.id))
	return component.startErr
}

func (component *hostTestComponent) Drain(context.Context) error {
	*component.events = append(*component.events, "drain:"+string(component.id))
	return component.drainErr
}

func (component *hostTestComponent) Stop(context.Context) error {
	component.stopCalls++
	*component.events = append(*component.events, "stop:"+string(component.id))
	return component.stopErr
}

type ownedTaskComponent struct {
	exited chan struct{}

	stopObservedExit bool
}

func (component *ownedTaskComponent) Start(runtime Context) error {
	return runtime.Tasks().Go(func(ctx context.Context) {
		<-ctx.Done()
		close(component.exited)
	})
}

func (component *ownedTaskComponent) Stop(context.Context) error {
	select {
	case <-component.exited:
		component.stopObservedExit = true
	case <-time.After(time.Second):
	}
	return nil
}

// 第二个关闭调用的期限不能被第一个调用持有的阶段锁吞掉。
func TestHostConcurrentStopHonorsEachWaiterDeadline(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	current := &blockingStopComponent{entered: entered, release: release}
	host := NewHost(nil, []Registration{{ID: "blocked", Owner: current}}, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := make(chan error, 1)
	go func() { first <- host.Stop(t.Context()) }()
	<-entered
	second := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	go func() { second <- host.Stop(ctx) }()
	select {
	case err := <-second:
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrStopDeferred) {
			t.Fatalf("第二个等待者 = %v", err)
		}
	case <-time.After(time.Second):
		unblock()
		<-first
		<-second
		t.Fatal("并发关闭等待忽略了调用方期限")
	}
	unblock()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if current.calls != 1 {
		t.Fatalf("重复关闭资源: %d", current.calls)
	}
}

type blockingStopComponent struct {
	entered chan struct{}
	release chan struct{}

	calls int
}

func (*blockingStopComponent) Start(Context) error { return nil }
func (c *blockingStopComponent) Stop(context.Context) error {
	c.calls++
	close(c.entered)
	<-c.release
	return nil
}

// 已关闭资源的历史 deadline 是最终错误，不能推断为仍有实际工作未结束。
func TestHostTerminalDeadlineDoesNotBlockDependencyCleanup(t *testing.T) {
	events := []string{}
	closed := &hostTestComponent{id: "closed", events: &events, stopErr: context.DeadlineExceeded}
	host := NewHost(nil, []Registration{
		{ID: "dependency", Owner: &hostTestComponent{id: "dependency", events: &events}}, {ID: "closed", Owner: closed},
	}, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err := host.Stop(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrStopDeferred) {
			t.Fatalf("最终关闭错误 = %v", err)
		}
	}
	if !slices.Equal(events, []string{"start:dependency", "start:closed", "stop:closed", "stop:dependency"}) {
		t.Fatalf("依赖未关闭或重复关闭: %v", events)
	}
}

type cancelDuringStart struct {
	*hostTestComponent
	cancel func()
}

func (c *cancelDuringStart) Start(ctx Context) error {
	err := c.hostTestComponent.Start(ctx)
	c.cancel()
	return err
}

func TestHostCancellationRollsBackOnlyEnteredOwners(t *testing.T) {
	for _, phase := range []string{"before-next", "last"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			cause := errors.New("startup interrupted")
			var events []string
			owners := []Registration{{ID: "first", Owner: &cancelDuringStart{
				&hostTestComponent{id: "first", events: &events}, func() { cancel(cause) },
			}}}
			if phase == "before-next" {
				owners = append(owners, Registration{ID: "untouched", Owner: &hostTestComponent{id: "untouched", events: &events}})
			}
			host := NewHost(nil, owners, time.Second)
			t.Cleanup(func() { _ = host.Stop(context.Background()) })
			err := host.Start(ctx)
			if !errors.Is(err, cause) || !slices.Equal(events, []string{"start:first", "stop:first"}) {
				t.Fatalf("Start = %v, events = %v", err, events)
			}
		})
	}
}

type startOnly func(Context) error

func (f startOnly) Start(ctx Context) error { return f(ctx) }

func TestHostCanceledBeforeEntryCanStillStart(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("启动前取消")
	cancel(cause)
	starts := 0
	host := NewHost(nil, []Registration{{ID: "only", Owner: startOnly(func(Context) error { starts++; return nil })}}, time.Second)
	defer host.Stop(context.Background())
	if err := host.Start(ctx); !errors.Is(err, cause) || starts != 0 {
		t.Fatalf("已取消的启动 = %v, 次数 = %d", err, starts)
	}
	if err := host.Start(t.Context()); err != nil || starts != 1 {
		t.Fatalf("重新启动 = %v, 次数 = %d", err, starts)
	}
}

func TestHostRejectsInvalidOwnerBeforeStartup(t *testing.T) {
	var invalid *hostTestComponent
	for name, entry := range map[string]Registration{
		"重复登记": {ID: "first", Owner: startOnly(func(Context) error { return nil })},
		"空所有者": {ID: "second", Owner: invalid},
		"无效名称": {ID: " bad", Owner: startOnly(func(Context) error { return nil })},
	} {
		t.Run(name, func(t *testing.T) {
			started := false
			host := NewHost(nil, []Registration{
				{ID: "first", Owner: startOnly(func(Context) error { started = true; return nil })}, entry,
			}, time.Second)
			if err := host.Start(t.Context()); err == nil || started {
				t.Fatalf("启动错误 = %v, 已启动 = %v", err, started)
			}
		})
	}
}

type rollbackOwner struct {
	failedAt time.Time
	err      error
	deadline time.Time
}

func (o *rollbackOwner) Start(Context) error {
	o.failedAt = time.Now()
	return o.err
}
func (o *rollbackOwner) Stop(ctx context.Context) error {
	o.deadline, _ = ctx.Deadline()
	return ctx.Err()
}

// 使用回调返回和清理截止时刻核对预算，避免依赖真实启动耗时。
func TestHostRollbackBudgetStartsAtFailure(t *testing.T) {
	owner := &rollbackOwner{err: errors.New("资源只打开了一半")}
	entries := []Registration{{ID: "owner", Owner: owner}}
	host := NewHost(nil, entries, time.Second)
	entries[0].Owner = nil
	if err := host.Start(t.Context()); !errors.Is(err, owner.err) || errors.Is(err, ErrStopDeferred) {
		t.Fatalf("启动错误 = %v", err)
	}
	if owner.deadline.Before(owner.failedAt.Add(time.Second)) {
		t.Fatalf("回滚期限 = %v, 失败时间 = %v", owner.deadline, owner.failedAt)
	}
}

// 释放开始后只允许续等。部分资源已经回收，不能再向调用者报告可启动。
func TestHostDeferredStopCannotReopenOrDrain(t *testing.T) {
	var events []string
	blocked := &hostTestComponent{id: "worker", events: &events, stopErr: ErrStopDeferred}
	host := NewHost(nil, []Registration{
		{ID: "storage", Owner: &hostTestComponent{id: "storage", events: &events}},
		{ID: "worker", Owner: blocked},
		{ID: "client", Owner: &hostTestComponent{id: "client", events: &events}},
	}, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(t.Context()); !errors.Is(err, ErrStopDeferred) {
		t.Fatal(err)
	}
	if err := host.Start(t.Context()); !errors.Is(err, ErrHostStopped) {
		t.Errorf("释放期间启动 = %v", err)
	}
	if err := host.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	blocked.stopErr = nil
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:storage", "start:worker", "start:client", "stop:client", "stop:worker", "stop:worker", "stop:storage"}
	if !slices.Equal(events, want) {
		t.Fatalf("实际阶段 = %v", events)
	}
}

// 回调完成当前项后取消预算，下一项必须等显式续做。
type cancelAfterSuccess struct {
	*hostTestComponent
	drained, stopped context.CancelFunc
}

func (o *cancelAfterSuccess) Drain(ctx context.Context) error {
	defer o.drained()
	return o.hostTestComponent.Drain(ctx)
}

func (o *cancelAfterSuccess) Stop(ctx context.Context) error {
	defer o.stopped()
	return o.hostTestComponent.Stop(ctx)
}

func TestHostCancellationBetweenOwners(t *testing.T) {
	drain, cancelDrain := context.WithCancel(t.Context())
	defer cancelDrain()
	stop, cancelStop := context.WithCancel(t.Context())
	defer cancelStop()
	var events []string
	owner := &cancelAfterSuccess{
		hostTestComponent: &hostTestComponent{id: "owner", events: &events}, drained: cancelDrain, stopped: cancelStop,
	}
	host := NewHost(nil, []Registration{
		{ID: "store", Owner: &hostTestComponent{id: "store", events: &events}},
		{ID: "owner", Owner: owner},
	}, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.Drain(drain); !errors.Is(err, context.Canceled) {
		t.Fatalf("总期限已取消，排水结果 %v", err)
	}
	if err := host.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(stop); !errors.Is(err, ErrStopDeferred) || !errors.Is(err, context.Canceled) {
		t.Fatalf("总期限已取消，释放结果 %v", err)
	}
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:store", "start:owner", "drain:owner", "drain:store", "stop:owner", "stop:store"}
	if !slices.Equal(events, want) {
		t.Fatalf("重复执行或顺序错误 %v", events)
	}
}
