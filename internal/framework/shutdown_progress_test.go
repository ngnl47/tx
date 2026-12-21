package framework

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	controlpb "github.com/ngnl47/tx/modules/control/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type shutdownGate struct {
	*cleanupTestCMod
	pause func(context.Context) error
}

func (g *shutdownGate) Quiesce(ctx context.Context) error { return g.pause(ctx) }
func (*shutdownGate) WaitQuiesced(context.Context) error  { return nil }

// 两个方向都走实际控制口。观察者离开时，原轮仍持有入口排水权。
func TestControlAndStopShareDrain(t *testing.T) {
	for _, first := range []string{"control", "stop"} {
		t.Run(first, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			var calls, stops atomic.Int32
			gate := &shutdownGate{
				cleanupTestCMod: &cleanupTestCMod{id: "gate", stop: func(context.Context) error { stops.Add(1); return nil }},
				pause: func(ctx context.Context) error {
					if calls.Add(1) == 1 {
						close(entered)
					}
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			}
			app, err := New(Config{AppID: "shared-progress"}, WithService(testService{spec: Spec{Name: "game"}, mods: []CMod{gate}}))
			if err != nil {
				t.Fatal(err)
			}
			if err = app.Start(ctx, RunOptions{Services: []string{"game"}, ControlListen: "127.0.0.1:0"}); err != nil {
				t.Fatal(err)
			}
			defer func() { unblock(); _ = app.Stop(ctx) }()
			conn, err := grpc.NewClient(app.control.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			client := controlpb.NewLifecycleServiceClient(conn)
			root := app.runtime.lifecycle
			done := make(chan error, 1)
			if first == "stop" {
				go func() { done <- app.Stop(ctx) }()
			} else if _, err = client.Drain(ctx, &controlpb.Empty{}); err != nil {
				t.Fatal(err)
			}
			waitClosed(t, entered)
			if state, err := client.Status(ctx, &controlpb.Empty{}); err != nil || state.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINING {
				t.Fatalf("控制口未看到排水进度 %v，%v", state, err)
			}
			if _, err = client.Drain(ctx, &controlpb.Empty{}); err != nil {
				t.Fatal(err)
			}
			observer, leave := context.WithTimeout(ctx, 25*time.Millisecond)
			defer leave()
			if _, err = client.WaitDrained(observer, &controlpb.Empty{}); status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("控制口等待 %v", err)
			}
			if err = app.Drain(observer); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("本地等待 %v", err)
			}
			if err = app.Stop(observer); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errStopDeferred) {
				t.Fatalf("并发关闭等待 %v", err)
			}
			if calls.Load() != 1 || stops.Load() != 0 || root.Err() != nil {
				t.Fatalf("等待超时干扰排水，关准入 %d，释放 %d，根 %v", calls.Load(), stops.Load(), root.Err())
			}
			unblock()
			if first == "control" {
				if _, err = client.WaitDrained(ctx, &controlpb.Empty{}); err != nil {
					t.Fatal(err)
				}
				if stops.Load() != 0 || root.Err() != nil {
					t.Fatal("控制面排水提前释放资源")
				}
				err = app.Stop(ctx)
			} else {
				err = <-done
			}
			if err != nil || calls.Load() != 1 || stops.Load() != 1 || root.Err() == nil {
				t.Fatalf("收尾 %v，关准入 %d，释放 %d，根 %v", err, calls.Load(), stops.Load(), root.Err())
			}
		})
	}
}

// 运行信号不取消宿主根。加入入口排水的 Run 既不能重新计时，也不能越过仍在执行的回调。
func TestRunJoinsActiveDrain(t *testing.T) {
	for _, expired := range []bool{false, true} {
		name := "完成"
		if expired {
			name = "超时"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				signal, cancel := context.WithCancel(t.Context())
				defer cancel()
				release := make(chan struct{})
				var calls, flushes, stops int
				var deadline time.Time
				gate := &shutdownGate{
					cleanupTestCMod: &cleanupTestCMod{id: "execution", stop: func(context.Context) error { stops++; return nil }},
					pause: func(ctx context.Context) error {
						calls++
						if calls == 1 {
							deadline, _ = ctx.Deadline()
							<-release
						}
						return ctx.Err()
					},
				}
				cfg := Config{AppID: "join-drain", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: time.Minute}}}
				app, err := New(cfg, WithService(flushTestService{
					testService: testService{spec: Spec{Name: "game"}, mods: []CMod{gate}},
					flush: func(ctx context.Context) error {
						flushes++
						if d, _ := ctx.Deadline(); !expired && !d.Equal(deadline) {
							t.Errorf("排水加入后延长期限 %v → %v", deadline, d)
						}
						return nil
					},
				}))
				if err != nil {
					t.Fatal(err)
				}
				run, drain := make(chan error, 1), make(chan error, 1)
				go func() { run <- app.Run(signal, RunOptions{Services: []string{"game"}}) }()
				synctest.Wait()
				root := app.runtime.lifecycle
				go func() { drain <- app.Drain(t.Context()) }()
				synctest.Wait()
				time.Sleep(time.Second)
				cancel()
				synctest.Wait()
				if expired {
					time.Sleep(2 * time.Minute)
					synctest.Wait()
				}
				if len(run) != 0 || calls != 1 || flushes != 0 || stops != 0 || root.Err() != nil {
					t.Errorf("原回调仍在执行，Run 返回 %d，关准入 %d，写回 %d，释放 %d，根 %v", len(run), calls, flushes, stops, root.Err())
				}
				close(release)
				drainErr, runErr := <-drain, <-run
				if expired {
					if !errors.Is(drainErr, context.DeadlineExceeded) || !errors.Is(runErr, context.DeadlineExceeded) || !errors.Is(runErr, errStopDeferred) || stops != 0 || root.Err() != nil {
						t.Fatalf("超时未保留资源 Drain %v，Run %v，释放 %d，根 %v", drainErr, runErr, stops, root.Err())
					}
					if err := app.Stop(t.Context()); err != nil {
						t.Fatal(err)
					}
				} else if drainErr != nil || runErr != nil {
					t.Fatalf("Drain %v，Run %v", drainErr, runErr)
				}
				if flushes != 1 || stops != 1 || root.Err() == nil {
					t.Fatalf("写回 %d，释放 %d，根 %v", flushes, stops, root.Err())
				}
			})
		})
	}
}

// 模组在总期限到达后才确认写回成功。保留这个确认，下一轮再开始释放。
func TestLateWriteConfirmationRetainsDependencies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var writes, releases int
		mod := &cleanupTestCMod{id: "writeback", drain: func(ctx context.Context) error {
			writes++
			<-ctx.Done()
			return nil
		}}
		cfg := Config{AppID: "late-write", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: time.Second}}}
		app, err := New(cfg, WithService(testService{spec: Spec{Name: "game"}, mods: []CMod{mod}, stop: func(context.Context) error { releases++; return nil }}))
		if err != nil {
			t.Fatal(err)
		}
		if err = app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
			t.Fatal(err)
		}
		root := app.runtime.lifecycle
		err = app.Stop(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errStopDeferred) || releases != 0 || root.Err() != nil {
			t.Errorf("已超时却进入释放阶段，关闭 %v，释放 %d，根 %v", err, releases, root.Err())
		}
		if err = app.Stop(t.Context()); err != nil || writes != 1 || releases != 1 {
			t.Fatalf("续做 %v，写回 %d，释放 %d", err, writes, releases)
		}
	})
}

// 外部 Stop 在根任务上超时，Run 可能在执行者返回后才被调度。
func TestRunObservesDeferredStopThatCanceledRoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		releases := 0
		store := &cleanupTestCMod{id: "store", stop: func(context.Context) error { releases++; return nil }}
		cfg := Config{AppID: "late-run", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: time.Second}}}
		app, err := New(cfg, WithService(testService{spec: Spec{Name: "game"}, mods: []CMod{store}}))
		if err != nil {
			t.Fatal(err)
		}
		if err = app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		root := app.runtime.lifecycle
		if err = root.Go(func(ctx context.Context) { <-ctx.Done(); <-release }); err != nil {
			t.Fatal(err)
		}
		err = app.Stop(t.Context())
		close(release)
		synctest.Wait()
		if !errors.Is(err, errStopDeferred) || !errors.Is(err, context.DeadlineExceeded) || root.Err() == nil || releases != 0 {
			t.Fatalf("根任务未完成，关闭 %v，释放 %d", err, releases)
		}
		if got := app.stopAfterRun(); !errors.Is(got, context.DeadlineExceeded) || releases != 0 {
			t.Errorf("Run 隐式重试，关闭 %v，释放 %d", got, releases)
		}
		if err = app.Stop(t.Context()); err != nil || releases != 1 {
			t.Fatalf("显式续做 %v，释放 %d", err, releases)
		}
	})
}

// 同一批等待者须读到首次写回失败，即使失败后立刻显式续做。
func TestConcurrentStopKeepsJoinedFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		failure := errors.New("首次写回失败")
		writes := 0
		service := flushTestService{
			testService: testService{spec: Spec{Name: "game"}, drain: func(context.Context) error { <-release; return nil }},
			flush: func(context.Context) error {
				writes++
				if writes == 1 {
					return failure
				}
				return nil
			},
		}
		app, err := New(Config{AppID: "shared-failure"}, WithService(service))
		if err != nil {
			t.Fatal(err)
		}
		if err = app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
			t.Fatal(err)
		}
		if err = app.BeginDrain(t.Context()); err != nil {
			t.Fatal(err)
		}
		const callers = 8
		results := make(chan error, callers)
		for range callers {
			go func() { results <- app.Stop(t.Context()) }()
		}
		synctest.Wait()
		close(release)
		for i := range callers {
			if err = <-results; !errors.Is(err, failure) {
				t.Errorf("同轮等待者 %d 未收到首次错误 %v", i, err)
			}
			if i == 0 {
				if err = app.Stop(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		}
		if writes != 2 {
			t.Fatalf("共写回 %d 次", writes)
		}
	})
}
