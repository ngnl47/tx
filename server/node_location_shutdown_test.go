package server_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	node "github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/server"
)

// 走正式 Server.Stop：保留 Locator 绑定时仍等完整 Node.Close，再写回、确认、销毁。
func TestLocatedNodeClosePrecedesWriteBackAndExit(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		name := "normal"
		if cancelWait {
			name = "canceled_wait"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			network := openNetwork(t)
			confirmCtx, cancelConfirm := context.WithCancel(ctx)
			defer cancelConfirm()
			store := &sharedDrainStore{}
			hookEntered, hookRelease, taskRelease := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var hookOnce, taskOnce sync.Once
			unblockHook := func() { hookOnce.Do(func() { close(hookRelease) }) }
			unblockTask := func() { taskOnce.Do(func() { close(taskRelease) }) }
			var proxy *node.Node
			var taskDone atomic.Bool
			destroyed := func() bool { return len(network.members(t)) == 0 }
			var flushes, hooks atomic.Int32
			writeFailure := errors.New("final write failed")
			app, err := server.New(server.Config{AppID: "located-close", Cluster: network.config}).CMods(store).
				Services(server.ServiceRegistration{
					Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode, store.Spec().ID}},
					Factory: func(c server.Context) (server.Service, error) {
						proxy = c.CModNode()
						if err := proxy.OnClose(func() { hooks.Add(1); close(hookEntered); <-hookRelease }); err != nil {
							return nil, err
						}
						return &serviceCloseFixture{
							start: func(context.Context) error {
								if err := proxy.BindLocal(ctx, 1001); err != nil {
									return err
								}
								return proxy.Task(func() { <-taskRelease; taskDone.Store(true) })
							},
							stop: func(context.Context) error {
								if flushes.Load() != 2 || store.closed.Load() {
									return errors.New("服务收尾早于最终写回或依赖已关闭")
								}
								// 服务收尾已完成，取消本轮关闭期限，让真正的退出登记失败。
								cancelConfirm()
								return nil
							},
							flush: func(context.Context) error {
								if proxy.State() != cluster.Shut || !taskDone.Load() || store.closed.Load() || destroyed() {
									return errors.New("完整 Close 结束前写回或依赖提前关闭")
								}
								if flushes.Add(1) == 1 {
									return writeFailure
								}
								return nil
							},
						}, nil
					},
				}).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err = app.Start(ctx, server.RunOptions{Services: []string{"game"}}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			stopCtx, stopCancel := context.WithCancel(ctx)
			defer stopCancel()
			go func() { done <- app.Stop(stopCtx) }()
			t.Cleanup(func() {
				unblockHook()
				unblockTask()
				// 失败复现也要结束原 Close，不能把测试 goroutine 留在绑定等待上。
				_ = network.Locator.UnbindNode(context.Background(), 1001, "game", proxy.ID())
				_ = app.Stop(context.Background())
			})
			select {
			case <-hookEntered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			unblockHook()
			select {
			case err := <-done:
				t.Fatalf("原生 Task 未结束就返回: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			if flushes.Load() != 0 || store.closed.Load() || destroyed() {
				t.Fatal("Task 未退出前已写回或销毁依赖")
			}
			if cancelWait {
				stopCancel()
				select {
				case err := <-done:
					t.Fatalf("等待取消不能代替原生 Task 退出: %v", err)
				case <-time.After(20 * time.Millisecond):
				}
			}
			unblockTask()
			select {
			case err = <-done:
				if cancelWait {
					if !errors.Is(err, context.Canceled) || flushes.Load() != 0 {
						t.Fatalf("过期关闭应保留未写回阶段: err=%v flushes=%d", err, flushes.Load())
					}
					err = app.Stop(ctx)
				}
				if !errors.Is(err, writeFailure) {
					t.Fatalf("未传回写回错误: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("原生工作已退出，Stop 仍被保留的 Locator 绑定阻塞")
			}
			confirmed, err := network.Confirmed(ctx, proxy.ID())
			if err != nil || confirmed || store.closed.Load() || destroyed() {
				t.Fatal("写回失败仍确认退出或释放依赖")
			}
			if err = app.Stop(confirmCtx); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "正常退出") {
				t.Fatalf("未传回退出确认错误: %v", err)
			}
			if confirmed, err := network.Confirmed(ctx, proxy.ID()); err != nil || confirmed || store.closed.Load() || destroyed() {
				t.Fatalf("确认失败仍登记退出或释放依赖: confirmed=%v err=%v", confirmed, err)
			}
			if err = app.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			confirmed, err = network.Confirmed(ctx, proxy.ID())
			if err != nil {
				t.Fatal(err)
			}
			owner, _ := network.Locator.LocateNode(ctx, 1001, "game")
			if !confirmed || owner != proxy.ID() || !destroyed() || !store.closed.Load() || hooks.Load() != 1 || flushes.Load() != 2 {
				t.Fatalf("退出结果错误: confirmed=%v owner=%s destroyed=%v store=%v hooks=%d flushes=%d", confirmed, owner, destroyed(), store.closed.Load(), hooks.Load(), flushes.Load())
			}
		})
	}
}
