package server_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
	"github.com/ngnl47/tx/server"
	"google.golang.org/grpc"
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
			members := newRPCNodeRegistry()
			network := &nodeTestTransport{members: members, clients: map[string]*grpc.ClientConn{}}
			defer network.Close()
			records := &locatedCloseRecords{nodes: make(map[int64]string), exits: make(map[string]bool)}
			store := &sharedDrainStore{}
			hookEntered, hookRelease, taskRelease := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var hookOnce, taskOnce sync.Once
			unblockHook := func() { hookOnce.Do(func() { close(hookRelease) }) }
			unblockTask := func() { taskOnce.Do(func() { close(taskRelease) }) }
			var proxy *node.Proxy
			var taskDone, destroyed atomic.Bool
			var flushes, hooks atomic.Int32
			writeFailure := errors.New("final write failed")
			confirmFailure := errors.New("exit record unavailable")
			records.confirmError = confirmFailure
			records.beforeConfirm = func() error {
				if proxy.GetState() != cluster.Shut || !taskDone.Load() || flushes.Load() != 2 || store.closed.Load() {
					return errors.New("确认早于完整 Close/最终写回或依赖已关闭")
				}
				return nil
			}
			app, err := server.New(server.Config{AppID: "located-close"}).CMods(store).
				Services(server.ServiceRegistration{
					Spec: server.ServiceSpec{Name: "game", Requires: []server.CModID{server.CModNode, store.Spec().ID}},
					Node: &server.NodeSpec{ConfirmExit: records.Confirm, Requires: []server.CModID{store.Spec().ID}, Factory: func(_ server.Context, id server.NodeIdentity) (*node.Node, error) {
						n := node.NewNode(node.WithID(id.ID), node.WithName(id.Name), node.WithAddr("127.0.0.1:0"), node.WithRegistry(members), node.WithLocator(records), node.WithTransporter(network))
						proxy = n.Proxy()
						proxy.AddHookListener(cluster.Close, func(*node.Proxy) { hooks.Add(1); close(hookEntered); <-hookRelease })
						proxy.AddHookListener(cluster.Destroy, func(*node.Proxy) { destroyed.Store(true) })
						return n, nil
					}},
					Factory: func(server.Context) (server.Service, error) {
						return &serviceCloseFixture{
							start: func(context.Context) error {
								if err := proxy.BindNode(ctx, 1001); err != nil {
									return err
								}
								return proxy.Task(func() { <-taskRelease; taskDone.Store(true) })
							},
							flush: func(context.Context) error {
								if proxy.GetState() != cluster.Shut || !taskDone.Load() || store.closed.Load() || destroyed.Load() {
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
				_ = proxy.ReleaseNodeBindings()
				records.mu.Lock()
				records.confirmError = nil
				records.mu.Unlock()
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
			if flushes.Load() != 0 || store.closed.Load() || destroyed.Load() {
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
			confirmed, _ := records.Confirmed(ctx, proxy.GetID())
			if confirmed || store.closed.Load() || destroyed.Load() {
				t.Fatal("写回失败仍确认退出或释放依赖")
			}
			if err = app.Stop(ctx); !errors.Is(err, confirmFailure) {
				t.Fatalf("未传回退出确认错误: %v", err)
			}
			if store.closed.Load() || destroyed.Load() {
				t.Fatal("确认失败释放了依赖")
			}
			records.mu.Lock()
			records.confirmError = nil
			records.mu.Unlock()
			if err = app.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			confirmed, _ = records.Confirmed(ctx, proxy.GetID())
			owner, _ := records.LocateNode(ctx, 1001, "game")
			if !confirmed || owner != proxy.GetID() || !destroyed.Load() || !store.closed.Load() || hooks.Load() != 1 || flushes.Load() != 2 {
				t.Fatalf("退出结果错误: confirmed=%v owner=%s destroyed=%v store=%v hooks=%d flushes=%d", confirmed, owner, destroyed.Load(), store.closed.Load(), hooks.Load(), flushes.Load())
			}
		})
	}
}

// 只替代外部持久资源；原生 Node 计数、Close、RPC 和框架收尾均真实执行。
type locatedCloseRecords struct {
	nodeLocator
	mu            sync.Mutex
	nodes         map[int64]string
	exits         map[string]bool
	confirmError  error
	beforeConfirm func() error
}

func (r *locatedCloseRecords) BindNode(_ context.Context, id int64, _, nid string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[id] = nid
	return nil
}
func (r *locatedCloseRecords) BindNodeIfAbsent(_ context.Context, id int64, _, nid string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes[id] == "" {
		r.nodes[id] = nid
	}
	return r.nodes[id], nil
}
func (r *locatedCloseRecords) LocateNode(_ context.Context, id int64, _ string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodes[id], nil
}
func (r *locatedCloseRecords) UnbindNode(_ context.Context, id int64, _, nid string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes[id] == nid {
		delete(r.nodes, id)
	}
	return nil
}
func (r *locatedCloseRecords) Confirm(_ context.Context, nid string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.beforeConfirm != nil {
		if err := r.beforeConfirm(); err != nil {
			return err
		}
	}
	if r.confirmError != nil {
		return r.confirmError
	}
	r.exits[nid] = true
	return nil
}
func (r *locatedCloseRecords) Confirmed(_ context.Context, nid string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.exits[nid], nil
}
