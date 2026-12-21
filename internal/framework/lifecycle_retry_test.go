package framework

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/control"
)

// 同一阻塞分别出现在正常 CMod 关闭、CMod 启动失败及服务初始化回滚中。
func TestLifecycleCleanupDeadlineAndRetry(t *testing.T) {
	for _, mode := range []string{"cmod-stop", "cmod-start-failure", "service-init-failure"} {
		t.Run(mode, func(t *testing.T) {
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var resourceStops, dependencyStops atomic.Int32
			startFailure := errors.New("初始化失败")
			work := func(tasks lifecycle.Tasks) error {
				return tasks.Go(func(ctx context.Context) { <-ctx.Done(); <-release })
			}
			dependency := &cleanupTestCMod{id: "dependency", stop: func(context.Context) error { dependencyStops.Add(1); return nil }}
			owner := &cleanupTestCMod{id: "owner",
				start: func(c CModContext) error {
					if mode == "service-init-failure" {
						return nil
					}
					if err := work(c.Tasks()); err != nil {
						return err
					}
					if mode == "cmod-start-failure" {
						return startFailure
					}
					return nil
				}, stop: func(context.Context) error { resourceStops.Add(1); return nil },
			}
			service := testService{spec: Spec{Name: "game"}, mods: []CMod{dependency, owner}, start: func(c Context) error {
				if mode != "service-init-failure" {
					return nil
				}
				if err := work(c.Tasks()); err != nil {
					return err
				}
				return startFailure
			}}
			config := Config{AppID: "cleanup-retry"}
			config.Runtime.Lifecycle.DrainTimeout = 20 * time.Millisecond
			app, err := New(config, WithService(service))
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				err := app.Start(t.Context(), RunOptions{Services: []string{"game"}})
				if mode == "cmod-stop" && err == nil {
					err = app.Stop(context.Background())
				}
				result <- err
			}()
			select {
			case err := <-result:
				if !errors.Is(err, errStopDeferred) || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("未按期限保留关闭状态: %v", err)
				}
				if mode != "cmod-stop" && !errors.Is(err, startFailure) {
					t.Fatalf("丢失原启动错误: %v", err)
				}
			case <-time.After(time.Second):
				unblock()
				<-result
				_ = app.Stop(context.Background())
				t.Fatal("清理未遵守配置期限")
			}
			t.Cleanup(func() { unblock(); _ = app.Stop(context.Background()) })
			if app.runtime == nil || dependencyStops.Load() != 0 || resourceStops.Load() != 0 {
				t.Fatal("实际工作未结束就释放了 CMod 资源")
			}
			if err := app.Stop(context.Background()); !errors.Is(err, errStopDeferred) {
				t.Fatalf("阻塞期间重试 = %v", err)
			}
			unblock()
			if err := app.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if app.runtime != nil || dependencyStops.Load() != 1 || resourceStops.Load() != 1 {
				t.Fatal("退出后未恰好释放一次资源")
			}
			if err := app.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 物理清理跨轮中断时，已关闭的所有者只能贡献一次最终错误，不能影响已确认的交接。
func TestPhysicalStopResumesAfterDrained(t *testing.T) {
	var events []string
	serviceErr := errors.New("服务清理失败")
	moduleErr := errors.New("模组清理失败")
	first, cancel := context.WithCancel(t.Context())
	defer cancel()
	var retry bool
	dependency := &cleanupTestCMod{id: "dependency", stop: func(context.Context) error {
		events = append(events, "dependency")
		if !retry {
			retry = true
			return component.ErrStopDeferred
		}
		return nil
	}}
	owner := &cleanupTestCMod{id: "owner", stop: func(context.Context) error {
		events = append(events, "owner")
		return moduleErr
	}}
	app, err := New(Config{AppID: "physical-stop"},
		WithService(
			testService{spec: Spec{Name: "game"}, mods: []CMod{dependency, owner}, stop: func(context.Context) error {
				events = append(events, "game")
				return serviceErr
			}},
			testService{spec: Spec{Name: "gate"}, stop: func(context.Context) error {
				events = append(events, "gate")
				return nil
			}},
		),
		WithSetup(func(c Context) (func(), error) {
			return func() { events = append(events, "setup1") }, c.Tasks().Go(func(ctx context.Context) {
				<-ctx.Done()
				events = append(events, "root")
			})
		}),
		WithSetup(func(Context) (func(), error) {
			return func() {
				events = append(events, "setup2")
				cancel()
			}, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"game", "gate"}}); err != nil {
		t.Fatal(err)
	}
	defer app.Stop(context.Background())
	if err = app.Drain(t.Context()); err != nil || len(events) != 0 {
		t.Fatalf("交接前已执行物理清理 %v: %v", events, err)
	}
	err = app.Stop(first)
	want := []string{"gate", "game", "root", "setup2"}
	if !errors.Is(err, context.Canceled) || !errors.Is(err, serviceErr) || !errors.Is(err, errStopDeferred) || !slices.Equal(events, want) {
		t.Fatalf("首轮收尾 %v: %v", events, err)
	}
	check := func(stage string, deferred bool, more ...string) {
		t.Helper()
		err := app.Stop(t.Context())
		want = append(want, more...)
		if errors.Is(err, errStopDeferred) != deferred || !slices.Equal(events, want) {
			t.Fatalf("%s 物理释放顺序 %v: %v", stage, events, err)
		}
		for _, cause := range []error{serviceErr, moduleErr} {
			if !errors.Is(err, cause) || strings.Count(err.Error(), cause.Error()) != 1 {
				t.Errorf("%s 最终诊断丢失或重复: %v", stage, err)
			}
		}
		if app.Status().State != control.StateDrained || app.WaitDrained(t.Context()) != nil {
			t.Fatalf("%s 清理失败撤销了已确认的交接", stage)
		}
	}
	check("模组暂缓", true, "setup1", "owner", "dependency")
	check("完成", false, "dependency")
	check("重复关闭", false)
}

type cleanupTestCMod struct {
	id    CModID
	start func(CModContext) error
	stop  func(context.Context) error
	drain func(context.Context) error
}

func (m *cleanupTestCMod) Spec() CModSpec { return CModSpec{ID: m.id} }
func (m *cleanupTestCMod) Start(c CModContext) error {
	if m.start != nil {
		return m.start(c)
	}
	return nil
}
func (m *cleanupTestCMod) Stop(ctx context.Context) error {
	if m.stop != nil {
		return m.stop(ctx)
	}
	return nil
}
func (m *cleanupTestCMod) Drain(ctx context.Context) error {
	if m.drain != nil {
		return m.drain(ctx)
	}
	return nil
}

func TestCModStopRetryDoesNotRepeatFinishedStages(t *testing.T) {
	var flushes, drains, serviceStops, cleanups, stops int
	owner := &cleanupTestCMod{id: "owner", drain: func(context.Context) error { drains++; return nil }, stop: func(ctx context.Context) error {
		stops++
		if stops == 1 {
			<-ctx.Done()
			return errors.Join(component.ErrStopDeferred, ctx.Err())
		}
		return nil
	}}
	app, err := New(Config{AppID: "stop-stages", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: 20 * time.Millisecond}}},
		WithService(flushTestService{testService: testService{spec: Spec{Name: "game"}, mods: []CMod{owner}, stop: func(context.Context) error { serviceStops++; return nil }}, flush: func(context.Context) error { flushes++; return nil }}))
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	app.cleanups = append(app.cleanups, func() { cleanups++ })
	if err := app.Stop(t.Context()); !errors.Is(err, errStopDeferred) {
		t.Fatalf("Stop = %v", err)
	}
	if app.Context() != nil {
		t.Fatal("最终释放重试期间仍暴露运行中服务")
	}
	if err := app.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if flushes != 1 || drains != 1 || serviceStops != 1 || cleanups != 1 || stops != 2 {
		t.Fatalf("重复收尾: flush=%d drain=%d service=%d cleanup=%d stop=%d", flushes, drains, serviceStops, cleanups, stops)
	}
}

func TestFailedCModStartupDoesNotDrainPartialComponent(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	var drains atomic.Int32
	failure := errors.New("启动未完成")
	partial := &cleanupTestCMod{id: "partial", start: func(c CModContext) error {
		if err := c.Tasks().Go(func(ctx context.Context) { <-ctx.Done(); <-release }); err != nil {
			return err
		}
		return failure
	}, drain: func(context.Context) error { drains.Add(1); return nil }}
	app, err := New(Config{AppID: "partial-start", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: 20 * time.Millisecond}}},
		WithService(testService{spec: Spec{Name: "game"}, mods: []CMod{partial}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unblock(); _ = app.Stop(context.Background()) })
	if err := app.Start(t.Context(), RunOptions{Services: []string{"game"}}); !errors.Is(err, failure) || !errors.Is(err, errStopDeferred) {
		t.Fatalf("Start = %v", err)
	}
	unblock()
	if err := app.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if drains.Load() != 0 {
		t.Fatal("对初始化未完成的组件执行了正常排水")
	}
}

func TestCModTasksHideOwnership(t *testing.T) {
	check := func(ctx context.Context) error {
		if _, ok := ctx.(interface{ Cancel() bool }); ok {
			return errors.New("任务视图暴露 Cancel")
		}
		if _, ok := ctx.(interface{ Wait() }); ok {
			return errors.New("任务视图暴露 Wait")
		}
		return nil
	}
	checkTasks := func(tasks lifecycle.Tasks) error {
		if err := check(tasks); err != nil {
			return err
		}
		result := make(chan error, 1)
		if err := tasks.Go(func(ctx context.Context) { result <- check(ctx) }); err != nil {
			return err
		}
		return <-result
	}
	t.Run("cmod", func(t *testing.T) {
		root := lifecycle.NewWaitGroupContext(t.Context())
		defer func() { root.Cancel(); root.Wait() }()
		server := &Server{runtime: &runtime{lifecycle: root}}
		host := newCModHost(server, []CMod{&cleanupTestCMod{id: "owner", start: func(c CModContext) error { return checkTasks(c.Tasks()) }}})
		defer host.Stop(context.Background())
		if err := host.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// 服务释放自己的发送器时，进程级传输入口必须仍然有效。
func TestServiceStopPrecedesRootCancellation(t *testing.T) {
	var app *Server
	service := testService{spec: Spec{Name: "game"}, stop: func(context.Context) error {
		if err := app.runtime.lifecycle.Err(); err != nil {
			return err
		}
		return nil
	}}
	var err error
	app, err = New(Config{AppID: "service-stop-order"}, WithService(service))
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	if err := app.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}
