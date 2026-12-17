package discovery

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	txlog "github.com/ngnl47/tx/log"
)

func TestRuntimeStatusAndCloseOwnership(t *testing.T) {
	registry := &runtimeRegistryFake{}
	registration := &runtimeRegistrationFake{}
	runtime, err := newRuntime(registry, registration)
	if err != nil {
		t.Fatalf("newRuntime: %v", err)
	}
	if runtime.Directory() == nil {
		t.Fatal("Runtime did not expose cached directories")
	}
	if err := runtime.MarkRunning(context.Background()); err != nil {
		t.Fatalf("MarkRunning: %v", err)
	}
	if err := runtime.MarkDraining(context.Background()); err != nil {
		t.Fatalf("MarkDraining: %v", err)
	}
	if err := runtime.MarkStopping(context.Background()); err != nil {
		t.Fatalf("MarkStopping: %v", err)
	}
	want := []Status{StatusRunning, StatusDraining, StatusStopping}
	if !slices.Equal(registration.statuses, want) {
		t.Fatalf("statuses = %v, want %v", registration.statuses, want)
	}

	const callers = 4
	var group sync.WaitGroup
	group.Add(callers)
	for range callers {
		go func() {
			defer group.Done()
			if err := runtime.Close(context.Background()); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	group.Wait()
	if registry.closeCalls != 1 || registration.closeCalls != 1 {
		t.Fatalf("close calls = registry:%d registration:%d, want 1 each", registry.closeCalls, registration.closeCalls)
	}
}

func TestRuntimeWaitReadyRequiresMemberSnapshot(t *testing.T) {
	runtime, err := newRuntime(&runtimeRegistryFake{}, &runtimeRegistrationFake{})
	if err != nil {
		t.Fatalf("newRuntime: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runtime.WaitReady(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady error = %v, want context canceled", err)
	}
}

type watchRegistry struct {
	runtimeRegistryFake
	watch func(context.Context, *ServiceDirectory) error
}

func (r *watchRegistry) Watch(ctx context.Context, d *ServiceDirectory) error { return r.watch(ctx, d) }

func TestRuntimeCloseReportsRuntimeClosed(t *testing.T) {
	registration := newRuntimeRegistrationFake()
	runtime, err := newRuntime(&runtimeRegistryFake{}, registration)
	if err != nil {
		t.Fatalf("newRuntime: %v", err)
	}
	if err := runtime.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-runtime.Done():
	case <-t.Context().Done():
		t.Fatal("Runtime.Done was not closed")
	}
	if err := runtime.Err(); !errors.Is(err, ErrRuntimeClosed) {
		t.Fatalf("Runtime.Err = %v, want ErrRuntimeClosed", err)
	}
}

func TestRuntimeMapsRegistrationLossToIdentityLost(t *testing.T) {
	registration := newRuntimeRegistrationFake()
	runtime, err := newRuntime(&runtimeRegistryFake{}, registration)
	if err != nil {
		t.Fatalf("newRuntime: %v", err)
	}
	registration.finish(ErrEtcdLeaseLost)
	select {
	case <-runtime.Done():
	case <-t.Context().Done():
		t.Fatal("Runtime.Done was not closed")
	}
	if err := runtime.Err(); !errors.Is(err, ErrRuntimeIdentityLost) || !errors.Is(err, ErrEtcdLeaseLost) {
		t.Fatalf("Runtime.Err = %v, want identity lost with lease cause", err)
	}
}

func TestRuntimeCloseDoesNotMaskIdentityAlreadyLost(t *testing.T) {
	registration := newRuntimeRegistrationFake()
	registration.errEntered = make(chan struct{}, 1)
	registration.errGate = make(chan struct{})
	registration.closeEntered = make(chan struct{}, 1)
	runtime, err := newRuntime(&runtimeRegistryFake{}, registration)
	if err != nil {
		t.Fatalf("newRuntime: %v", err)
	}
	registration.finish(ErrEtcdLeaseLost)
	select {
	case <-registration.errEntered:
	case <-t.Context().Done():
		t.Fatal("registration loss observer did not start")
	}
	closeResult := make(chan error, 1)
	go func() { closeResult <- runtime.Close(context.Background()) }()
	select {
	case <-registration.closeEntered:
	case <-t.Context().Done():
		t.Fatal("registration close did not start")
	}
	close(registration.errGate)
	if err := <-closeResult; err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-runtime.Done():
	case <-t.Context().Done():
		t.Fatal("Runtime.Done was not closed")
	}
	if err := runtime.Err(); !errors.Is(err, ErrRuntimeIdentityLost) || !errors.Is(err, ErrEtcdLeaseLost) {
		t.Fatalf("Runtime.Err = %v, want identity loss with lease cause", err)
	}
}

type runtimeRegistryFake struct {
	closeCalls int
}

func (*runtimeRegistryFake) Watch(ctx context.Context, _ *ServiceDirectory) error {
	<-ctx.Done()
	return ctx.Err()
}

func (registry *runtimeRegistryFake) Close() error {
	registry.closeCalls++
	return nil
}

type runtimeRegistrationFake struct {
	statuses   []Status
	closeCalls int

	identity RuntimeIdentity
	instance Instance

	mu   sync.Mutex
	done chan struct{}
	err  error

	// 只执行一次完成发布；done 的取值与 err 仍由 mu 保护。
	doneOnce sync.Once

	errEntered   chan struct{}
	errGate      chan struct{}
	closeEntered chan struct{}
}

func newRuntimeRegistrationFake() *runtimeRegistrationFake {
	return &runtimeRegistrationFake{done: make(chan struct{})}
}

func (registration *runtimeRegistrationFake) SetStatus(_ context.Context, status Status) error {
	registration.statuses = append(registration.statuses, status)
	return nil
}

func (registration *runtimeRegistrationFake) Close(context.Context) error {
	registration.closeCalls++
	if registration.closeEntered != nil {
		select {
		case registration.closeEntered <- struct{}{}:
		default:
		}
	}
	registration.finish(ErrRegistrationDone)
	return nil
}

func (registration *runtimeRegistrationFake) Done() <-chan struct{} {
	registration.mu.Lock()
	if registration.done == nil {
		registration.done = make(chan struct{})
	}
	done := registration.done
	registration.mu.Unlock()
	return done
}

func (registration *runtimeRegistrationFake) Err() error {
	registration.mu.Lock()
	err := registration.err
	errEntered := registration.errEntered
	errGate := registration.errGate
	registration.mu.Unlock()
	if errEntered != nil {
		select {
		case errEntered <- struct{}{}:
		default:
		}
	}
	if errGate != nil {
		<-errGate
	}
	return err
}

func (registration *runtimeRegistrationFake) Identity() RuntimeIdentity {
	return registration.identity
}

func (registration *runtimeRegistrationFake) Instance() Instance {
	return cloneInstance(registration.instance)
}

func (registration *runtimeRegistrationFake) finish(err error) {
	registration.doneOnce.Do(func() {
		registration.mu.Lock()
		registration.err = err
		if registration.done == nil {
			registration.done = make(chan struct{})
		}
		done := registration.done
		registration.mu.Unlock()
		close(done)
	})
}

// 断线后不使用旧快照；下一轮首份快照完整替换成员，并拒绝旧轮次发布。
func TestRuntimeWatchRebuildsMembersAndRejectsLateSnapshot(t *testing.T) {
	a := Instance{ID: "a", Services: []string{"game"}, Endpoint: "127.0.0.1:1", Status: StatusRunning}
	b := Instance{ID: "b", Services: []string{"game"}, Endpoint: "127.0.0.1:2", Status: StatusRunning}
	c := Instance{ID: "c", Services: []string{"game"}, Endpoint: "127.0.0.1:3", Status: StatusDraining}
	firstReady, fail := make(chan struct{}), make(chan struct{})
	var old *ServiceDirectory
	var firstContext context.Context
	registry := &watchRegistry{watch: func(ctx context.Context, d *ServiceDirectory) error {
		old = d
		firstContext = ctx
		if err := d.Replace([]Instance{a}); err != nil {
			return err
		}
		close(firstReady)
		<-fail
		return errors.New("成员 Watch 断线")
	}}
	r, err := newRuntime(registry, newRuntimeRegistrationFake())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.watchOnce(t.Context()) }()
	<-firstReady
	if err := r.WaitReady(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(fail)
	if err := <-done; err == nil {
		t.Fatal("未返回 Watch 失败")
	}
	if firstContext.Err() != context.Canceled {
		t.Fatal("Watch 返回后未取消该轮底层监听")
	}
	if _, found := r.Directory().LookupInstance(a.ID); found {
		t.Fatal("失效后仍可见旧成员")
	}
	if err := old.Replace([]Instance{a}); !errors.Is(err, context.Canceled) {
		t.Fatalf("迟到快照未拒绝: %v", err)
	}
	readyCtx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	if err := r.WaitReady(readyCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("旧就绪状态被复用: %v", err)
	}
	cancel()
	registry.watch = func(ctx context.Context, d *ServiceDirectory) error {
		if err := d.Replace([]Instance{b, c}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	next, stop := context.WithCancel(t.Context())
	defer stop()
	go func() { done <- r.watchOnce(next) }()
	if err := r.WaitReady(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, found := r.Directory().LookupInstance(a.ID); found {
		t.Fatal("恢复后仍保留已下线的 A")
	}
	if got, found := r.Directory().LookupInstance(c.ID); !found || got.Status != StatusDraining {
		t.Fatalf("C 状态未补齐: %+v %t", got, found)
	}
	if got := r.Directory().RunningInstances("game"); len(got) != 1 || got[0].ID != b.ID {
		t.Fatalf("恢复后可用成员错误: %+v", got)
	}
	if err := old.Replace([]Instance{a}); !errors.Is(err, context.Canceled) {
		t.Fatalf("旧轮次覆盖新快照: %v", err)
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRuntimeWatchFailureCycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var output bytes.Buffer
		txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
		defer txlog.SetDefault(nil)
		var attempts int
		fail := make(chan struct{})
		registry := &watchRegistry{watch: func(ctx context.Context, d *ServiceDirectory) error {
			attempts++
			if attempts == 2 {
				return errors.New("permission denied")
			}
			if attempts == 4 {
				if err := d.Replace(nil); err != nil {
					return err
				}
				if err := d.Replace(nil); err != nil {
					return err
				}
				<-fail
			}
			return errors.New("registry offline")
		}}
		r, err := newRuntime(registry, newRuntimeRegistrationFake())
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close(context.Background())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- r.Watch(ctx) }()
		synctest.Wait()
		time.Sleep(3*runtimeWatchRetryDelay + time.Millisecond)
		synctest.Wait()
		if ready, failures := r.WatchSnapshot(); !ready || failures != 3 {
			t.Errorf("新快照应有效且保留前三次错误，实际 %t %d", ready, failures)
		}
		close(fail)
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if ready, failures := r.WatchSnapshot(); ready || failures != 4 {
			t.Errorf("再次中断应撤下快照，取消不累加错误，实际 %t %d", ready, failures)
		}
		lines := strings.Split(strings.TrimSpace(output.String()), "\n")
		if attempts != 4 || len(lines) != 5 || !strings.Contains(lines[0], "watch interrupted") || !strings.Contains(lines[1], "permission denied") ||
			!strings.Contains(lines[3], "watch recovered") || !strings.Contains(lines[4], "watch interrupted") {
			t.Fatalf("重建 %d 次，期望各轮中断原因、有效快照恢复和再次中断，实际 %s", attempts, output.String())
		}
	})
}
