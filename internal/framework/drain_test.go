package framework

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/control"
)

func newDrainServer(t *testing.T, drain func(context.Context) error, timeout time.Duration) *Server {
	t.Helper()
	cfg := Config{AppID: "drain", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: timeout}}}
	app, err := New(cfg, WithService(testService{spec: Spec{Name: "game"}, drain: drain}))
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return app
}

func TestDrainCoordinatorWaitsForHost(t *testing.T) {
	host := &blockingDrainHost{started: make(chan struct{}), release: make(chan struct{})}
	coordinator := newDrainServer(t, host.Drain, time.Second)
	if err := coordinator.BeginDrain(context.Background()); err != nil {
		t.Fatalf("BeginDrain returned error: %v", err)
	}
	select {
	case <-host.started:
	case <-time.After(time.Second):
		t.Fatal("host Drain was not started")
	}
	if got := coordinator.Status().State; got != control.StateDraining {
		t.Fatalf("state = %v, want draining", got)
	}
	waiting := make(chan error, 1)
	go func() { waiting <- coordinator.WaitDrained(context.Background()) }()
	select {
	case err := <-waiting:
		t.Fatalf("WaitDrained returned before host drain: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(host.release)
	if err := <-waiting; err != nil {
		t.Fatalf("WaitDrained returned error: %v", err)
	}
	if got := coordinator.Status().State; got != control.StateDrained {
		t.Fatalf("state = %v, want drained", got)
	}
}

func TestDrainCoordinatorFailsWhenServerDrainTimesOut(t *testing.T) {
	host := &contextDrainHost{}
	coordinator := newDrainServer(t, host.Drain, 5*time.Millisecond)
	if err := coordinator.BeginDrain(context.Background()); err != nil {
		t.Fatalf("BeginDrain returned error: %v", err)
	}
	err := coordinator.WaitDrained(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitDrained error = %v, want deadline exceeded", err)
	}
	status := coordinator.Status()
	if status.State != control.StateFailed || status.Error == "" {
		t.Fatalf("status = %#v, want failed with diagnostic", status)
	}
	host.recovered = true
	if err := coordinator.BeginDrain(context.Background()); err != nil {
		t.Fatalf("retry BeginDrain: %v", err)
	}
	if err := coordinator.WaitDrained(context.Background()); err != nil {
		t.Fatalf("retry WaitDrained: %v", err)
	}
	if coordinator.Status().State != control.StateDrained {
		t.Fatal("retry did not finish drain")
	}
}

type contextDrainHost struct{ recovered bool }

func TestServiceDrainCallbackFailureCanBeRetried(t *testing.T) {
	calls := 0
	want := errors.New("drain temporarily unavailable")
	root := lifecycle.NewWaitGroupContext(context.Background())
	defer root.Cancel()
	host := &serviceHost{started: []startedService{{phase: &servicePhase{}, ingress: lifecycle.NewIngress(root), service: testService{
		spec: Spec{Name: "game"},
		drain: func(context.Context) error {
			calls++
			if calls == 1 {
				return want
			}
			return nil
		},
	}}}}
	if err := host.drain(context.Background()); !errors.Is(err, want) {
		t.Fatalf("first drain: %v", err)
	}
	if err := host.drain(context.Background()); err != nil {
		t.Fatalf("retry drain: %v", err)
	}
	if calls != 2 {
		t.Fatalf("drain calls = %d", calls)
	}
}

func (host *contextDrainHost) Drain(ctx context.Context) error {
	if host.recovered {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

type blockingDrainHost struct {
	started chan struct{}
	release chan struct{}
}

func (host *blockingDrainHost) Drain(context.Context) error {
	if host.started != nil {
		close(host.started)
	}
	if host.release != nil {
		<-host.release
	}
	return nil
}
