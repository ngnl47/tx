package tests

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/server"
)

// 用本地规则和内存接收端代替外部 SDK，装配、后台任务与关闭全部经过正式宿主。
type reviewOptions struct {
	Pattern string
	Record  func(string)
}

func (reviewOptions) CModName() string { return "content-review" }

type contentReview struct {
	CMods struct{ Report func(string) }
	opts  reviewOptions
	rule  *regexp.Regexp
}

func (r *contentReview) Start(cmod.Context) error {
	r.opts.Record("review.start")
	var err error
	r.rule, err = regexp.Compile(r.opts.Pattern)
	return err
}

func (r *contentReview) Blocked(text string) bool {
	if !r.rule.MatchString(text) {
		return false
	}
	r.CMods.Report("review.blocked")
	return true
}

func (r *contentReview) Stop(context.Context) error {
	r.opts.Record("review.stop")
	return nil
}

type analyticsOptions struct{ Record func(string) }

func (analyticsOptions) CModName() string { return "analytics" }

type analytics struct {
	opts    analyticsOptions
	pending chan string
	done    chan struct{}
	finish  func()
}

func (a *analytics) Start(ctx cmod.Context) error {
	a.opts.Record("analytics.start")
	a.pending = make(chan string, 2)
	a.done = make(chan struct{})
	a.finish = sync.OnceFunc(func() { close(a.pending) })
	return ctx.Tasks().Go(func(task context.Context) {
		defer close(a.done)
		for {
			select {
			case <-task.Done(): // 部分启动回滚没有正常排水阶段。
				return
			case event, ok := <-a.pending:
				if !ok {
					return
				}
				a.opts.Record(event)
			}
		}
	})
}

func (a *analytics) Report(event string) { a.pending <- event }

// 所有生产者已经结束，此时才能关闭上报队列。等待超时后允许继续等待。
func (a *analytics) Drain(ctx context.Context) error {
	a.finish()
	select {
	case <-a.done:
		a.opts.Record("analytics.drained")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *analytics) Stop(context.Context) error {
	a.opts.Record("analytics.stop")
	return nil
}

func extensionProject() server.Project {
	return server.Project{CMods: []cmod.Registration{
		cmod.Define(cmod.Spec{
			Name:     "content-review",
			Requires: []cmod.Requirement{cmod.Require("analytics")},
		}, func(opts reviewOptions) (*contentReview, error) {
			return &contentReview{opts: opts}, nil
		}, cmod.Export("Blocked", func(r *contentReview) func(string) bool { return r.Blocked })),
		cmod.Define(cmod.Spec{Name: "analytics"}, func(opts analyticsOptions) (*analytics, error) {
			return &analytics{opts: opts}, nil
		}, cmod.Export("Report", func(a *analytics) func(string) { return a.Report })),
	}}
}

type extensionService struct {
	CMods struct {
		Blocked func(string) bool
		Report  func(string)
	}
}

func (s *extensionService) Init(context.Context) error {
	if s.CMods.Blocked("正常") || !s.CMods.Blocked("违规") {
		return errors.New("审核规则未生效")
	}
	return nil
}

func (s *extensionService) Flush(context.Context) error {
	s.CMods.Report("game.flush")
	return nil
}

func TestProjectCModExtensions(t *testing.T) {
	project := extensionProject()
	for _, tc := range []struct {
		name   string
		direct bool
	}{
		{"服务和审核分别声明上报", true},
		{"服务不能借用审核的上报权限", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var events []string
			record := func(event string) { events = append(events, event) }
			reg := server.ServiceRegistration{
				Spec: server.ServiceSpec{
					Name: "game",
					Requires: []cmod.Requirement{
						reviewOptions{Pattern: "违规", Record: record},
						cmod.When(tc.direct, cmod.Require("analytics")),
					},
					Defaults: []cmod.Requirement{analyticsOptions{Record: record}},
				},
				Instance: &extensionService{},
			}
			app, err := project.New(server.Config{AppID: "extensions"}).Services(reg).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(t.Context(), server.RunOptions{Services: []string{"game"}})
			if !tc.direct {
				if err == nil || !strings.Contains(err.Error(), "CMods.Report") || len(events) != 0 {
					t.Fatalf("应在取得资源前拒绝缺少直接依赖的字段，实际 %v，事件 %v", err, events)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := app.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := []string{"analytics.start", "review.start", "review.blocked", "game.flush", "analytics.drained", "review.stop", "analytics.stop"}
			if !slices.Equal(events, want) {
				t.Fatalf("启动、上报与释放顺序 %v，期望 %v", events, want)
			}
		})
	}
}
