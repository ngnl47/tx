package framework

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/control"
)

func TestServiceDrainResumesIncompleteServices(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(t.Context())
	defer root.Cancel()
	var calls []string
	service := func(name string, firstErr error) startedService {
		return startedService{
			phase: &servicePhase{}, ingress: lifecycle.NewIngress(root),
			service: testService{spec: Spec{Name: name}, drain: func(context.Context) error {
				calls = append(calls, name)
				err := firstErr
				firstErr = nil
				return err
			}},
		}
	}
	busy := errors.New("业务仍在排水")
	host := &serviceHost{started: []startedService{service("game", nil), service("pvp", busy)}}
	if err := host.drain(t.Context()); !errors.Is(err, busy) {
		t.Fatalf("首次排水 = %v", err)
	}
	if err := host.drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"pvp", "game", "pvp"}; !slices.Equal(calls, want) {
		t.Fatalf("排水回调 = %v，期望 %v", calls, want)
	}
}

type progressCMod struct {
	cmodLifecycleFake
	pauseErr, waitErr, confirmErr, removeErr error
}

func (m *progressCMod) record(stage string, firstErr *error) error {
	*m.events = append(*m.events, stage+":"+string(m.id))
	err := *firstErr
	*firstErr = nil
	return err
}

func (m *progressCMod) Quiesce(context.Context) error {
	return m.record("pause", &m.pauseErr)
}

func (m *progressCMod) WaitQuiesced(context.Context) error {
	return m.record("wait", &m.waitErr)
}

func (m *progressCMod) ConfirmExit(context.Context) error {
	return m.record("confirm", &m.confirmErr)
}

func TestExecutionQuiesceResumesIncompleteSteps(t *testing.T) {
	var events []string
	pauseErr, waitErr := errors.New("关闭准入失败"), errors.New("等待执行退出失败")
	host := newCModHost(&Server{runtime: &runtime{}}, []CMod{
		&progressCMod{cmodLifecycleFake: cmodLifecycleFake{id: "game", events: &events}, waitErr: waitErr},
		&progressCMod{cmodLifecycleFake: cmodLifecycleFake{id: "pvp", events: &events}, pauseErr: pauseErr},
		&progressCMod{cmodLifecycleFake: cmodLifecycleFake{id: "sched", events: &events}},
	})
	drain := func() error {
		return errors.Join(host.quiesce(t.Context()), host.waitQuiesced(t.Context()))
	}
	if err := drain(); !errors.Is(err, pauseErr) || !errors.Is(err, waitErr) {
		t.Fatalf("首次排水 = %v", err)
	}
	if err := drain(); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"pause:sched", "pause:pvp", "pause:game", "wait:sched", "wait:game",
		"pause:pvp", "wait:pvp", "wait:game",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("执行入口排水 = %v，期望 %v", events, want)
	}
}

func (m *progressCMod) DrainResponses(context.Context) error { return nil }
func (m *progressCMod) Deregister(context.Context) error {
	return m.record("remove", &m.removeErr)
}

// 用两个真实装配作用域验证：部分交接不是进程完成，重试只补不确定的动作。
func TestConfirmExitResumesIncompleteOwners(t *testing.T) {
	var events []string
	busy := errors.New("退出确认未完成")
	unavailable := errors.New("业务登记仍在")
	game := &progressCMod{cmodLifecycleFake: cmodLifecycleFake{id: "game", events: &events}}
	pvp := &progressCMod{cmodLifecycleFake: cmodLifecycleFake{id: "pvp", events: &events}, confirmErr: busy, removeErr: unavailable}
	service := func(mod *progressCMod) Service {
		return testService{spec: Spec{Name: string(mod.id)}, mods: []CMod{Borrow("due-node", mod, nil)}}
	}
	app, err := New(Config{AppID: "multi-handoff"}, WithService(service(game), service(pvp)))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"game", "pvp"}}); err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	for _, want := range []error{busy, unavailable} {
		if err := app.Drain(t.Context()); !errors.Is(err, want) || app.Status().State != control.StateFailed || app.Context() == nil {
			t.Fatalf("未完成的实例交接 %v %v", err, app.Status())
		}
	}
	if err := app.Drain(t.Context()); err != nil || app.Status().State != control.StateDrained {
		t.Fatalf("未完成进程交接 %v", err)
	}
	if err := app.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:game", "start:pvp", "pause:pvp", "pause:game", "wait:pvp", "wait:game", "drain:pvp", "drain:game", "confirm:game", "remove:game", "confirm:pvp", "confirm:pvp", "remove:pvp", "remove:pvp", "stop:pvp", "stop:game"}
	if !slices.Equal(events, want) {
		t.Fatalf("交接顺序 %v，期望 %v", events, want)
	}
}
