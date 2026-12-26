package server_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/server"
)

type inputService struct {
	events    []string
	admission lifecycle.Admission
	finish    func()
}

func (s *inputService) Init(ctx context.Context) error {
	s.admission = server.ServiceContext(ctx).Admission()
	return nil
}
func (s *inputService) Start(context.Context) error {
	s.events = append(s.events, "ready")
	return nil
}
func (s *inputService) Drain(context.Context) error {
	s.events = append(s.events, "service drain")
	if s.finish != nil {
		s.finish()
		s.finish = nil
	}
	return nil
}
func (s *inputService) Flush(context.Context) error {
	if s.finish != nil {
		return errors.New("在途业务尚未结束就开始最终写回")
	}
	s.events = append(s.events, "flush")
	return nil
}

type projectInput struct {
	name    string
	events  *[]string
	open    func() error
	start   func()
	waitErr error
}

func (m *projectInput) Start(cmod.Context) error { return nil }
func (m *projectInput) OpenInput(context.Context) error {
	*m.events = append(*m.events, "open "+m.name)
	return m.open()
}
func (m *projectInput) StartInput() {
	*m.events = append(*m.events, "start "+m.name)
	if m.start != nil {
		m.start()
	}
}
func (m *projectInput) Quiesce(context.Context) error {
	*m.events = append(*m.events, "pause "+m.name)
	return nil
}
func (m *projectInput) WaitQuiesced(context.Context) error {
	*m.events = append(*m.events, "wait "+m.name)
	err := m.waitErr
	m.waitErr = nil
	return err
}
func (m *projectInput) Stop(context.Context) error {
	*m.events = append(*m.events, "stop "+m.name)
	return nil
}

// 输入资源准备失败时不能开始领取。服务已经放行业务，回滚仍要先停领并等待服务排空。
func TestProjectInputLifecycle(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(map[bool]string{true: "部分开放回滚", false: "排水重试"}[rollback], func(t *testing.T) {
			s := new(inputService)
			failed := errors.New("部分开放失败")
			busy := errors.New("尚有工作")
			defs := []cmod.Registration{}
			var requires []cmod.Requirement
			for _, name := range []string{"a", "b", "c"} {
				requires = append(requires, cmod.Require(name))
				defs = append(defs, cmod.Define(cmod.Spec{Name: name}, func(cmod.Unit) (*projectInput, error) {
					m := &projectInput{name: name, events: &s.events}
					m.open = func() error {
						if name == "a" {
							done, err := s.admission.Enter()
							s.finish = done
							return err
						}
						if name == "b" && rollback {
							return failed
						}
						return nil
					}
					if name == "b" && !rollback {
						m.waitErr = busy
					}
					return m, nil
				}))
			}
			app, err := (server.Project{CMods: defs}).New(server.Config{AppID: "inputs"}).Services(server.ServiceRegistration{
				Spec: server.ServiceSpec{Name: "game", Requires: requires}, Instance: s,
			}).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(t.Context(), server.RunOptions{Services: []string{"game"}})
			want := []string{"ready", "open a", "open b"}
			if rollback {
				if !errors.Is(err, failed) {
					t.Fatalf("未返回开放错误 %v，经过 %v", err, s.events)
				}
				want = append(want, "pause b", "pause a", "wait b", "wait a")
			} else {
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, "open c", "start a", "start b", "start c", "pause c", "pause b", "pause a", "wait c", "wait b", "wait a")
				if err = app.Stop(t.Context()); !errors.Is(err, busy) || !slices.Equal(s.events, want) {
					t.Fatalf("输入未排空时应保留执行和资源 %v，经过 %v", err, s.events)
				}
				if err = app.Stop(t.Context()); err != nil {
					t.Fatal(err)
				}
				want = append(want, "wait b")
			}
			want = append(want, "service drain", "flush", "stop c", "stop b", "stop a")
			if !slices.Equal(s.events, want) {
				t.Fatalf("阶段错误 %v，期望 %v", s.events, want)
			}
		})
	}
}

// 外部准入已经关闭，尚未排空的输入仍需为已领取任务激活并调用 Actor。
func TestProjectInputKeepsActorAvailable(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	busy := errors.New("已领取的任务仍在执行")
	var events []string
	def := cmod.Define(cmod.Spec{Name: "inbox"}, func(cmod.Unit) (*projectInput, error) {
		return &projectInput{name: "inbox", events: &events, open: func() error { return nil }, waitErr: busy}, nil
	})
	var kind *actor.Kind
	service := &nodeFixture{init: func(n *actor.Runtime, _ server.Context) error {
		var err error
		kind, err = n.RegisterActorKind("reward", 4, nil)
		if err != nil {
			return err
		}
		return kind.AddMethod(1, func(actor.Context, any) ([]byte, error) { return []byte("done"), nil })
	}}
	project := server.Project{CMods: []cmod.Registration{def}}
	app, err := project.New(server.Config{AppID: "input-actor", Cluster: testClusterConfig(t)}).
		Services(nodeRegistration("game", service, cmod.Require("inbox"))).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(ctx, server.RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := app.Stop(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err = app.Drain(ctx); !errors.Is(err, busy) {
		t.Fatalf("提前排空输入 %v", err)
	}
	a, _, err := kind.Activate(ctx, 47)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan actor.Result, 1)
	if err = a.Submit(ctx, 47, 1, nil, func(r actor.Result) { result <- r }); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-result:
		if r.Err != nil || string(r.Body) != "done" {
			t.Fatalf("已领任务执行失败 %+v", r)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
