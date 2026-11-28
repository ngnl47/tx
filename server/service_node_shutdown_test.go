package server_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
	"github.com/dobyte/due/v2/etc"
	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/server"
)

// 进程统一等全部已接纳事务后，才允许任一服务保存最终快照。
func TestProcessDrainWaitsAllProcedureBeforeServiceFlush(t *testing.T) {
	store := &sharedDrainStore{}
	wb := &sharedDrainWriteBack{}
	procedure, err := server.NewCModProcedureBuilder().WriteBack(wb).Build()
	if err != nil {
		t.Fatal(err)
	}
	entered, release, started := make(chan struct{}), make(chan struct{}), make(chan struct{}, 2)
	closing := make(chan struct{}, 2)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var flushes atomic.Int32
	var pending *txn.Future
	builder := server.New(server.Config{AppID: "process-drain"}).CMods(store, procedure)
	for _, name := range []string{"game", "fightroom"} {
		builder.Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode, server.CModProcedure, store.Spec().ID}},
			Node: &server.NodeSpec{Factory: testShutdownNode(func(p *node.Proxy) { p.AddHookListener(cluster.Close, func(*node.Proxy) { closing <- struct{}{} }) })},
			Factory: func(c server.Context) (server.Service, error) {
				return &serviceCloseFixture{
					start: func(context.Context) error {
						if name == "fightroom" {
							var err error
							pending, err = c.CModProcedure().Submit(t.Context(), drainProcedure{func(*txn.Tx) error { close(entered); <-release; store.uses.Add(1); return nil }})
							if err != nil {
								return err
							}
						}
						started <- struct{}{}
						return nil
					},
					flush: func(context.Context) error {
						flushes.Add(1)
						if store.uses.Load() != 1 {
							return errors.New("其他服务的事务尚未完成就开始最终写回")
						}
						if store.closed.Load() {
							return errors.New("存储已提前关闭")
						}
						return nil
					},
				}, nil
			},
		})
	}
	app, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context(), server.RunOptions{Services: []string{"game", "fightroom"}}); err != nil {
		t.Fatal(err)
	}
	<-started
	<-started
	<-entered
	done := make(chan error, 1)
	go func() { done <- app.Stop(t.Context()) }()
	<-closing
	<-closing
	select {
	case err := <-done:
		t.Fatalf("事务未结束，Stop 已返回: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if flushes.Load() != 0 {
		t.Error("未完成进程事务排水就开始服务 Flush")
	}
	if store.closed.Load() || wb.drains.Load() != 0 {
		t.Error("未完成事务排水就关闭共享写回/存储")
	}
	unblock()
	if err = pending.Await(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if flushes.Load() != 2 || !store.closed.Load() || wb.drains.Load() != 1 || wb.stops.Load() != 1 {
		t.Fatal("服务收尾或共享资源关闭次数错误")
	}
}

// Container 超时后仍保留整个进程的依赖；各 Node 已关闸，原 Hook 与 Flush 仍须完成。
func TestProcessContainerDeadlineRetainsDependencies(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := etc.Set("etc.shutdownMaxWaitTime", time.Millisecond); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = etc.Set("etc.shutdownMaxWaitTime", 30*time.Second) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, hookRelease, flushEntered, flushRelease, gameClosing := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var hookOnce, flushOnce sync.Once
	releaseHook := func() { hookOnce.Do(func() { close(hookRelease) }) }
	releaseFlush := func() { flushOnce.Do(func() { close(flushRelease) }) }
	t.Cleanup(func() { releaseHook(); releaseFlush() })
	store := &sharedDrainStore{}
	var hooks, flushes atomic.Int32
	builder := server.New(server.Config{AppID: "parallel-close"}).CMods(store)
	for _, name := range []string{"game", "world"} {
		builder.Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode, store.Spec().ID}},
			Node: &server.NodeSpec{Factory: testShutdownNode(func(p *node.Proxy) {
				if name == "game" {
					p.AddHookListener(cluster.Close, func(*node.Proxy) { close(gameClosing) })
				}
				if name == "world" {
					p.AddHookListener(cluster.Close, func(*node.Proxy) {
						hooks.Add(1)
						close(entered)
						<-hookRelease
						if store.closed.Load() {
							t.Error("原 Hook 结束前释放了存储")
						}
					})
				}
			})},
			Factory: func(server.Context) (server.Service, error) {
				return &serviceCloseFixture{
					start: func(context.Context) error {
						if name == "world" {
							time.AfterFunc(10*time.Millisecond, cancel)
						}
						return nil
					},
					flush: func(context.Context) error {
						if name == "world" {
							flushes.Add(1)
							close(flushEntered)
							<-flushRelease
						}
						if store.closed.Load() {
							return errors.New("Flush 依赖已关闭")
						}
						return nil
					},
				}, nil
			},
		})
	}
	app, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx, server.RunOptions{Services: []string{"game", "world"}}) }()
	for _, c := range []chan struct{}{entered, gameClosing} {
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			t.Fatal("两个 Node 未进入关闭")
		}
	}
	time.Sleep(5 * time.Millisecond) // 跨过 due Container 的等待上限，原 Hook 仍被明确阻塞。
	if store.closed.Load() {
		t.Fatal("Container 先到期提前关闭存储")
	}
	select {
	case err := <-done:
		t.Fatalf("原 Hook 未返回，Run 已结束: %v", err)
	default:
	}
	releaseHook()
	select {
	case <-flushEntered:
	case <-time.After(time.Second):
		t.Fatal("没有进入写回")
	}
	if store.closed.Load() {
		t.Fatal("写回完成前关闭存储")
	}
	select {
	case err := <-done:
		t.Fatalf("写回未结束，Run 已返回: %v", err)
	default:
	}
	releaseFlush()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !store.closed.Load() || hooks.Load() != 1 || flushes.Load() != 1 {
		t.Fatalf("关闭次数错误: hook=%d flush=%d", hooks.Load(), flushes.Load())
	}
}

func testShutdownNode(hook func(*node.Proxy)) server.NodeFactory {
	return func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
		n := node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"), node.WithRegistry(&nodeRegistry{}), node.WithLocator(nodeLocator{}))
		if hook != nil {
			hook(n.Proxy())
		}
		return n, nil
	}
}

type drainProcedure struct{ process func(*txn.Tx) error }

func (p drainProcedure) Locks(context.Context) (txn.Lockeys, error) { return nil, nil }
func (p drainProcedure) Process(tx *txn.Tx) error                   { return p.process(tx) }

type sharedDrainStore struct {
	closed atomic.Bool
	uses   atomic.Int32
}

func (*sharedDrainStore) Spec() server.CModSpec          { return server.CModSpec{ID: "test-storage"} }
func (*sharedDrainStore) Start(server.CModContext) error { return nil }
func (s *sharedDrainStore) Stop(context.Context) error   { s.closed.Store(true); return nil }

type sharedDrainWriteBack struct{ drains, stops atomic.Int32 }

func (*sharedDrainWriteBack) ComponentSpec() server.ComponentSpec {
	return server.ComponentSpec{Role: "writeback", Name: "test"}
}
func (*sharedDrainWriteBack) Validate(server.CModProcedureContext) error { return nil }
func (*sharedDrainWriteBack) Start(server.CModProcedureContext) error    { return nil }
func (w *sharedDrainWriteBack) Drain(context.Context) error              { w.drains.Add(1); return nil }
func (w *sharedDrainWriteBack) Stop(context.Context) error               { w.stops.Add(1); return nil }

type serviceCloseFixture struct{ init, start, flush, stop func(context.Context) error }

func (s *serviceCloseFixture) Init(ctx context.Context) error {
	if s.init != nil {
		return s.init(ctx)
	}
	return nil
}
func (s *serviceCloseFixture) Start(c context.Context) error {
	if s.start != nil {
		return s.start(c)
	}
	return nil
}
func (s *serviceCloseFixture) Flush(c context.Context) error {
	if s.flush != nil {
		return s.flush(c)
	}
	return nil
}
func (s *serviceCloseFixture) Stop(c context.Context) error {
	if s.stop != nil {
		return s.stop(c)
	}
	return nil
}

// 数据所有者的最终错误只上交一次；Run 不追加整轮 Stop 或提前销毁依赖。
func TestServiceNodeRunWriteFailureExit(t *testing.T) {
	if mode := os.Getenv("TX_NODE_WRITE_EXIT"); mode != "" {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := &sharedDrainStore{}
		failure := errors.New("mongo unavailable")
		calls := 0
		app, err := server.New(server.Config{AppID: "node-write-exit"}).CMods(store).Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: "world", Requires: []server.CModID{server.CModNode, store.Spec().ID}},
			Node: &server.NodeSpec{Factory: testShutdownNode(nil)},
			Factory: func(server.Context) (server.Service, error) {
				return &serviceCloseFixture{
					start: func(context.Context) error { time.AfterFunc(10*time.Millisecond, cancel); return nil },
					flush: func(context.Context) error {
						calls++
						if mode == "failure" {
							return fmt.Errorf("GDWorldBucket[17]: %w", failure)
						}
						return nil
					},
				}, nil
			},
		}).Build()
		if err == nil {
			err = app.Run(ctx, server.RunOptions{Services: []string{"world"}})
		}
		if calls != 1 || (mode == "failure" && (!errors.Is(err, failure) || store.closed.Load())) {
			fmt.Fprintln(os.Stderr, "关闭结果或资源保留错误", calls, err)
			os.Exit(2)
		}
		if mode == "success" && (err != nil || !store.closed.Load()) {
			os.Exit(2)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	for _, mode := range []string{"success", "failure"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServiceNodeRunWriteFailureExit$")
			cmd.Dir = t.TempDir()
			cmd.Env = append(os.Environ(), "TX_NODE_WRITE_EXIT="+mode)
			output, err := cmd.CombinedOutput()
			if mode == "success" {
				if err != nil {
					t.Fatalf("%v: %s", err, output)
				}
				return
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), "GDWorldBucket[17]") || !strings.Contains(string(output), "服务关闭失败") {
				t.Fatalf("退出=%v output=%s", err, output)
			}
		})
	}
}

// Init 完成但 Start 失败，也必须先结束原 Hook 再做最终快照和释放服务资源。
func TestServiceNodeStartFailureWaitsHookBeforeFlush(t *testing.T) {
	failure := errors.New("service start failed")
	procedure, err := server.NewCModProcedureBuilder().WriteBack(&sharedDrainWriteBack{}).Build()
	if err != nil {
		t.Fatal(err)
	}
	var hooks, flushes, stops, work atomic.Int32
	var executor txn.Executor
	app, err := server.New(server.Config{AppID: "start-failure-hook"}).CMods(procedure).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode, server.CModProcedure}},
		Node: &server.NodeSpec{Factory: testShutdownNode(func(p *node.Proxy) {
			p.AddHookListener(cluster.Close, func(*node.Proxy) {
				hooks.Add(1)
				if err := executor.Call(t.Context(), drainProcedure{func(*txn.Tx) error { work.Add(1); return nil }}); err != nil {
					t.Errorf("原 Hook 完成前事务已关闭: %v", err)
				}
			})
		})},
		Factory: func(c server.Context) (server.Service, error) {
			executor = c.CModProcedure()
			return &serviceCloseFixture{
				start: func(context.Context) error { return failure },
				flush: func(context.Context) error {
					flushes.Add(1)
					if work.Load() != 1 {
						t.Error("原 Hook 未完成就执行 Flush")
					}
					return nil
				},
				stop: func(context.Context) error {
					stops.Add(1)
					if work.Load() != 1 {
						t.Error("原 Hook 未完成就释放服务资源")
					}
					return nil
				},
			}, nil
		},
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), server.RunOptions{Services: []string{"game"}}); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if hooks.Load() != 1 || flushes.Load() != 1 || stops.Load() != 1 {
		t.Fatalf("hooks=%d flushes=%d stops=%d", hooks.Load(), flushes.Load(), stops.Load())
	}
}

// 半初始化的 Node 服务仍走原回滚，不再进入正常服务组重复 Flush/Stop。
func TestServiceNodeRollbackDoesNotRepeatServiceStop(t *testing.T) {
	store := &sharedDrainStore{}
	var stops, flushes, destroys atomic.Int32
	failure := errors.New("初始化未完成")
	builder := server.New(server.Config{AppID: "node-rollback"}).CMods(store)
	for _, name := range []string{"fightroom", "game"} {
		builder.Services(server.ServiceRegistration{
			Spec: server.ServiceSpec{Name: name, Requires: []server.CModID{server.CModNode, store.Spec().ID}},
			Node: &server.NodeSpec{Factory: testShutdownNode(func(p *node.Proxy) { p.AddHookListener(cluster.Destroy, func(*node.Proxy) { destroys.Add(1) }) })},
			Factory: func(server.Context) (server.Service, error) {
				return &serviceCloseFixture{
					init: func(context.Context) error {
						if name == "game" {
							return failure
						}
						return nil
					},
					flush: func(context.Context) error { flushes.Add(1); return nil },
					stop:  func(context.Context) error { stops.Add(1); return nil },
				}, nil
			},
		})
	}
	app, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), server.RunOptions{Services: []string{"fightroom", "game"}}); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if stops.Load() != 2 || destroys.Load() != 2 || flushes.Load() != 0 || !store.closed.Load() {
		t.Fatalf("stop=%d destroy=%d flush=%d store=%v", stops.Load(), destroys.Load(), flushes.Load(), store.closed.Load())
	}
}

// Start 的回滚尚未完成时，Run 只续原回滚；不能把半初始化服务当作已运行服务 Flush。
func TestServiceNodeRunContinuesInitializationRollback(t *testing.T) {
	store := &sharedDrainStore{}
	failure := errors.New("service init failed")
	var stops, flushes atomic.Int32
	app, err := server.New(server.Config{AppID: "run-rollback"}).CMods(store).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "world", Requires: []server.CModID{server.CModNode, store.Spec().ID}},
		Node: &server.NodeSpec{Factory: testShutdownNode(nil)},
		Factory: func(server.Context) (server.Service, error) {
			return &serviceCloseFixture{
				init:  func(context.Context) error { return failure },
				flush: func(context.Context) error { flushes.Add(1); return nil },
				stop: func(context.Context) error {
					if stops.Add(1) <= 2 {
						return component.ErrStopDeferred
					}
					return nil
				},
			}, nil
		},
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Run(t.Context(), server.RunOptions{Services: []string{"world"}})
	if !errors.Is(err, failure) || stops.Load() != 3 || flushes.Load() != 0 || !store.closed.Load() {
		t.Fatalf("err=%v stops=%d flushes=%d store=%v", err, stops.Load(), flushes.Load(), store.closed.Load())
	}
}

// 致命退出的 Stop 会唤醒 Run，两者必须等待同一轮关闭而非并发清理宿主。
func TestServiceNodeRunJoinsFatalStop(t *testing.T) {
	t.Chdir(t.TempDir())
	failure := errors.New("node runtime failed")
	var stops atomic.Int32
	app, err := server.New(server.Config{AppID: "run-fatal"}).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode}},
		Node: &server.NodeSpec{Factory: testShutdownNode(nil)},
		Factory: func(c server.Context) (server.Service, error) {
			return &serviceCloseFixture{
				start: func(context.Context) error {
					time.AfterFunc(10*time.Millisecond, func() { c.ReportFatal(failure) })
					return nil
				},
				stop: func(context.Context) error { stops.Add(1); return nil },
			}, nil
		},
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err = app.Run(ctx, server.RunOptions{Services: []string{"game"}}); !errors.Is(err, failure) || stops.Load() != 1 {
		t.Fatalf("Run=%v stops=%d", err, stops.Load())
	}
}

// Run 加入外部正在执行的 Stop 时，工作期限可到期，但不能先于原 Hook 返回入口。
func TestServiceNodeRunWaitsExistingStopHook(t *testing.T) {
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, entered, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	store := &sharedDrainStore{}
	cfg := server.Config{AppID: "join-slow-hook", Runtime: server.RuntimeConfig{Lifecycle: server.LifecycleConfig{DrainTimeout: 20 * time.Millisecond}}}
	app, err := server.New(cfg).CMods(store).Services(server.ServiceRegistration{
		Spec: server.ServiceSpec{Name: "world", Requires: []server.CModID{server.CModNode, store.Spec().ID}},
		Node: &server.NodeSpec{Factory: testShutdownNode(func(p *node.Proxy) { p.AddHookListener(cluster.Close, func(*node.Proxy) { close(entered); <-release }) })},
		Factory: func(server.Context) (server.Service, error) {
			return &serviceCloseFixture{start: func(context.Context) error { close(started); return nil }}, nil
		},
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unblock(); _ = app.Stop(context.Background()) })
	runDone, stopDone := make(chan error, 1), make(chan error, 1)
	go func() { runDone <- app.Run(ctx, server.RunOptions{Services: []string{"world"}}) }()
	<-started
	go func() { stopDone <- app.Stop(context.Background()) }()
	<-entered
	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("原 Hook 仍在运行，Run 提前返回: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if store.closed.Load() {
		t.Fatal("原 Hook 返回前释放了存储")
	}
	unblock()
	if err = <-stopDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err = <-runDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
