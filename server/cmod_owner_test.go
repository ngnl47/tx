package server_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/server"
)

// 某项测试只启用一次时，工厂返回该测试独占且需要断言状态的模组。
func fixtureProject[M cmod.Module](name string, m M) server.Project {
	return server.Project{CMods: []cmod.Registration{
		cmod.Define(cmod.Spec{Name: name}, func(cmod.Unit) (M, error) { return m, nil }),
	}}
}

// 只参加启动的模组，不要求实现其他生命周期方法。
type projectStart struct{ run func(cmod.Context) error }

func (p *projectStart) Start(ctx cmod.Context) error { return p.run(ctx) }

type projectReporter struct {
	events                []string
	exited                chan struct{}
	validateErr, startErr error
}

func (r *projectReporter) Validate() error {
	r.events = append(r.events, "validate")
	return r.validateErr
}

func (r *projectReporter) Start(ctx cmod.Context) error {
	r.events = append(r.events, "start")
	if err := ctx.Tasks().Go(func(task context.Context) {
		<-task.Done()
		close(r.exited)
	}); err != nil {
		return err
	}
	return r.startErr
}

func (r *projectReporter) Drain(context.Context) error {
	r.events = append(r.events, "drain")
	return nil
}

func (r *projectReporter) Stop(context.Context) error {
	r.events = append(r.events, "stop")
	select {
	case <-r.exited:
		return nil
	default:
		return errors.New("后台任务退出前释放了上报资源")
	}
}

// 项目对象即使有同名方法，也不能参与内部 Node 的正常退出登记。
func (r *projectReporter) ConfirmExit(context.Context) error {
	r.events = append(r.events, "confirm")
	return nil
}

func TestPublicCModLifecycle(t *testing.T) {
	failure := errors.New("上报初始化失败")
	for _, c := range []struct {
		name              string
		validate, start   error
		cancelBeforeStart bool
		want              []string
	}{
		{"预检失败", failure, nil, false, []string{"validate"}},
		{"启动取消", nil, nil, true, []string{"validate", "prepare"}},
		{"部分启动失败", nil, failure, false, []string{"validate", "prepare", "start", "stop"}},
		{"正常关闭", nil, nil, false, []string{"validate", "prepare", "start", "init", "drain", "stop"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			startup, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			reporter := &projectReporter{validateErr: c.validate, startErr: c.start, exited: make(chan struct{})}
			prepare := &projectStart{run: func(ctx cmod.Context) error {
				if _, ok := ctx.(server.Context); ok {
					t.Fatal("项目所有者取得了服务能力视图")
				}
				reporter.events = append(reporter.events, "prepare")
				if c.cancelBeforeStart {
					cancel(failure)
				}
				return nil
			}}
			unselected := &projectReporter{validateErr: errors.New("未选中的能力参与了预检")}
			project := server.Project{CMods: []cmod.Registration{
				cmod.Define(cmod.Spec{Name: "prepare"}, func(cmod.Unit) (*projectStart, error) { return prepare, nil }),
				cmod.Define(cmod.Spec{Name: "report", Requires: []cmod.Requirement{cmod.Require("prepare")}},
					func(cmod.Unit) (*projectReporter, error) { return reporter, nil }),
				cmod.Define(cmod.Spec{Name: "unselected"}, func(cmod.Unit) (*projectReporter, error) {
					t.Fatal("构造了未选中的模组")
					return unselected, nil
				}),
			}}
			app, err := project.New(server.Config{AppID: "project-owner"}).Services(
				registration("game", &initService{run: func(server.Context) error {
					reporter.events = append(reporter.events, "init")
					return nil
				}}, cmod.Require("report")),
				registration("other", &initService{}, cmod.Require("unselected")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(startup, server.RunOptions{Services: []string{"game"}})
			if c.validate != nil || c.start != nil || c.cancelBeforeStart {
				if !errors.Is(err, failure) {
					t.Fatalf("启动错误 = %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if err = app.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(reporter.events, c.want) || len(unselected.events) != 0 {
				t.Fatalf("已选阶段 = %v, 未选阶段 = %v", reporter.events, unselected.events)
			}
		})
	}
}
