package server_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/server"
)

// 两个真实实体宿主共用发现租约。回滚不签发退出证明，正常排水在同一修订撤销两条登记。
func TestEntityHostsShareDiscoveryLease(t *testing.T) {
	for _, phase := range []string{"rollback", "drain"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			network := openUnaryNetwork(t)
			observer, err := txetcd.New(ctx, txetcd.Config{Endpoints: network.config.Endpoints})
			if err != nil {
				t.Fatal(err)
			}
			defer observer.Close()
			prefix := network.config.DirectoryPrefix + "/"
			game, sched := &nodeFixture{}, &localActorService{name: "sched"}
			failure := errors.New("尚未完成启动")
			if phase == "rollback" {
				sched.start = func(context.Context) error { return failure }
			}
			app, err := server.New(network.configFor("handoff")).Services(
				nodeRegistration("game", game, cmod.Require("discovery")),
				registration("sched", sched, cmod.Require("discovery"), cmod.Require("entity-host"), cmod.Require("actor-runtime")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			defer app.Stop(context.Background())
			err = app.Start(ctx, server.RunOptions{Services: []string{"game", "sched"}})
			if phase == "rollback" {
				if !errors.Is(err, failure) {
					t.Fatalf("启动失败原因 %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				snapshot, err := observer.Snapshot(ctx, prefix)
				if err != nil || len(snapshot.Values) != 2 || snapshot.Values[0].LeaseID == 0 || snapshot.Values[0].LeaseID != snapshot.Values[1].LeaseID {
					t.Fatalf("发现登记未共用租约 %+v %v", snapshot, err)
				}
				if receivers := network.members(t); len(receivers) != 1 || receivers[0].ID != game.CMods.ActorRuntime.ID() {
					t.Fatalf("只有 Game 应公布单向接收端点，实际 %+v", receivers)
				}
				changes := observer.WatchPrefix(ctx, prefix, snapshot.Revision+1)
				if err := app.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				var revisions []int64
				for batch := range changes {
					if batch.Err != nil {
						t.Fatal(batch.Err)
					}
					for _, event := range batch.Events {
						if event.Type == txetcd.EventDelete {
							revisions = append(revisions, event.Value.ModRevision)
						}
					}
					if len(revisions) == 2 {
						break
					}
				}
				if len(revisions) != 2 || revisions[0] != revisions[1] {
					t.Fatalf("实例登记未随进程租约统一撤销 %v", revisions)
				}
			}
			if snapshot, err := observer.Snapshot(ctx, prefix); err != nil || len(snapshot.Values) != 0 {
				t.Fatalf("收尾残留登记 %+v %v", snapshot, err)
			}
			for _, id := range []string{game.CMods.ActorRuntime.ID(), sched.CMods.ActorRuntime.ID()} {
				if ok, err := network.Confirmed(ctx, id); err != nil || ok != (phase == "drain") {
					t.Fatalf("实例 %q 正常退出证明 %t %v", id, ok, err)
				}
			}
		})
	}
}

// 走正式 Server.Stop，保留 Locator 绑定时仍须等执行与通信退出，再写回、确认、销毁。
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
			var receiver *cluster.OneWay
			var host *server.EntityHost
			var execution *actor.Runtime
			var taskDone atomic.Bool
			destroyed := func() bool { return len(network.members(t)) == 0 }
			var flushes, hooks atomic.Int32
			writeFailure := errors.New("final write failed")
			app, err := fixtureProject("test-storage", store).New(server.Config{AppID: "located-close", Cluster: network.config}).Services(
				nodeRegistration("game", &nodeFixture{
					init: func(n *actor.Runtime, c server.Context) error {
						receiver, host, execution = c.CModOneWay(), c.CModEntityHost(), n
						return n.OnClose(func() { hooks.Add(1); close(hookEntered); <-hookRelease })
					},
					start: func(context.Context) error {
						return execution.Task(func() { <-taskRelease; taskDone.Store(true) })
					},
					stop: func(context.Context) error {
						if flushes.Load() != 2 || store.closed.Load() {
							return errors.New("服务收尾早于最终写回或依赖已关闭")
						}
						return nil
					},
					flush: func(context.Context) error {
						if receiver.State() != cluster.Shut || !taskDone.Load() || store.closed.Load() || destroyed() {
							return errors.New("完整 Close 结束前写回或依赖提前关闭")
						}
						if flushes.Add(1) == 1 {
							return writeFailure
						}
						// 业务快照已提交，但本轮期限在签发正常退出证明前结束。
						cancelConfirm()
						return nil
					},
				}, cmod.Require("test-storage")),
			).Build()
			if err != nil {
				t.Fatal(err)
			}
			if err = app.Start(ctx, server.RunOptions{Services: []string{"game"}}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			stopCtx, stopCancel := context.WithCancel(ctx)
			defer stopCancel()
			t.Cleanup(func() {
				unblockHook()
				unblockTask()
				_ = app.Stop(context.Background())
			})
			if _, err := host.BindLocal(ctx, 1001); err != nil {
				t.Fatal(err)
			}
			go func() { done <- app.Stop(stopCtx) }()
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
			confirmed, err := network.Confirmed(ctx, execution.ID())
			if err != nil || confirmed || store.closed.Load() || destroyed() {
				t.Fatal("写回失败仍确认退出或释放依赖")
			}
			if err = app.Drain(confirmCtx); !errors.Is(err, context.Canceled) {
				t.Fatalf("未传回交接取消错误: %v", err)
			}
			if confirmed, err := network.Confirmed(ctx, execution.ID()); err != nil || confirmed || store.closed.Load() || destroyed() {
				t.Fatalf("确认失败仍登记退出或释放依赖: confirmed=%v err=%v", confirmed, err)
			}
			if err = app.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if confirmed, err := network.Confirmed(ctx, execution.ID()); err != nil || !confirmed || !destroyed() || store.closed.Load() {
				t.Fatalf("Drained 必须先确认并撤销登记，仍保留存储 confirmed=%v err=%v", confirmed, err)
			}
			if err = app.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			confirmed, err = network.Confirmed(ctx, execution.ID())
			if err != nil {
				t.Fatal(err)
			}
			owner, _ := network.Locator.LocateNode(ctx, 1001, "game")
			if !confirmed || owner != execution.ID() || !destroyed() || !store.closed.Load() || hooks.Load() != 1 || flushes.Load() != 2 {
				t.Fatalf("退出结果错误: confirmed=%v owner=%s destroyed=%v store=%v hooks=%d flushes=%d", confirmed, owner, destroyed(), store.closed.Load(), hooks.Load(), flushes.Load())
			}
		})
	}
}
