package node

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/protocol/bon"
	"github.com/redis/go-redis/v9"
	pb "google.golang.org/grpc/health/grpc_health_v1"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(4 * time.Second):
		t.Fatal("等待状态转换超时")
	}
	panic("等待状态转换超时")
}

type fixture struct {
	Options
	ctx       context.Context
	namespace string
}

func setup(t *testing.T) *fixture {
	t.Helper()
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	ns := "tx-node-" + rand.Text()
	r, err := registry.Open([]string{etcd}, ns)
	check(t, err)
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	t.Cleanup(func() {
		defer db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := db.Del(ctx, ns+":locate:user:42:node", ns+":locate:user:43:node").Err(); err != nil {
			t.Error(err)
		}
	})
	l := locator.New(ctx, db, ns)
	t.Cleanup(func() { l.Close() })
	return &fixture{ctx: ctx, namespace: ns, Options: Options{ID: "game-1", Name: "game", Address: "127.0.0.1:0", MeshAddress: "127.0.0.1:0", Registry: r, Locator: l, Codec: testCodec(t), Unmarshal: bon.Unmarshal}}
}

func testCodec(t *testing.T) *packet.Codec {
	t.Helper()
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 4096})
	check(t, err)
	return codec
}

// 监听准备期间端口已独占，未公布的回滚不依赖 Serve 或正常退出证明。
func TestPrepareRollbackReleasesBothListeners(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	check(t, n.RegisterService(&pb.Health_ServiceDesc, pb.UnimplementedHealthServer{}))
	check(t, n.Prepare(f.ctx))
	t.Cleanup(func() { check(t, n.Destroy()) })
	endpoints := []string{n.rpc.Addr(), n.mesh.Addr()}
	for _, addr := range endpoints {
		if l, err := net.Listen("tcp", addr); err == nil {
			l.Close()
			t.Fatalf("未占用监听端口 %s", addr)
		}
	}
	check(t, n.Destroy())
	for _, addr := range endpoints {
		l, err := net.Listen("tcp", addr)
		check(t, err)
		check(t, l.Close())
	}
}

// 使用独立读取方，避免用本地 Watch 缓存代替成员注销证明。
func TestNodeDeregisterBeforeDestroy(t *testing.T) {
	f := setup(t)
	reader, err := registry.Open([]string{os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD")}, f.namespace)
	check(t, err)
	defer reader.Close()
	n := New(f.Options)
	check(t, n.RegisterService(&pb.Health_ServiceDesc, pb.UnimplementedHealthServer{}))
	check(t, n.Start(f.ctx))
	t.Cleanup(func() { check(t, n.Destroy()) })
	if err = n.Deregister(f.ctx); !errors.Is(err, ErrIllegalOperation) {
		t.Fatal("仍接纳业务时允许注销", err)
	}
	check(t, n.Close())
	stopped, cancel := context.WithCancel(f.ctx)
	cancel()
	if err = n.Deregister(stopped); !errors.Is(err, context.Canceled) {
		t.Fatal("未确认注销却返回成功", err)
	}
	checkMembers := func(state string) {
		t.Helper()
		for _, name := range []string{"node", "mesh"} {
			members, err := reader.Services(f.ctx, name)
			check(t, err)
			if state == "" {
				if len(members) != 0 {
					t.Fatalf("%s 残留登记 %v", name, members)
				}
			} else if len(members) != 1 || members[0].State != state {
				t.Fatalf("%s 实际登记 %v，预期状态 %q", name, members, state)
			}
		}
	}
	checkMembers(drpc.Hang.String())
	check(t, n.Deregister(f.ctx))
	checkMembers("")
	for _, name := range []string{"node", "mesh"} {
		check(t, f.Registry.Register(f.ctx, &registry.ServiceInstance{Name: name, ID: f.ID, State: drpc.Work.String()}))
	}
	check(t, n.Destroy())
	checkMembers(drpc.Work.String())
}

// 在成员进入 Work 前先收到自身定位，收尾不能漏等，也不能删除权威记录。
func TestBindingBeforeWork(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	var err error
	n.nodes, err = link.OpenNodes(f.ctx, f.Registry, f.Locator, link.ClientOptions(drpc.Node, f.ID, false), n.adjust)
	check(t, err)
	t.Cleanup(func() { check(t, n.Destroy()) })
	check(t, n.nodes.BindNode(f.ctx, 42, f.Name, f.ID))
	n.sealed = true
	n.state.Store(uint32(drpc.Work))
	check(t, n.Quiesce())
	if n.State() != drpc.Hang {
		t.Fatal("唯一的本地绑定没有阻止退出")
	}
	check(t, n.ReleaseNodeBindings())
	wait(t, n.done)
	if err := n.Task(func() {}); err != ErrNodeShutdown {
		t.Fatal("退出后接纳了任务", err)
	}
	check(t, n.Close())
	owner, err := n.nodes.LocateNode(f.ctx, 42, f.Name)
	check(t, err)
	if owner != f.ID {
		t.Fatal("退出清空了本地位置")
	}
	owner, err = f.Locator.LocateNode(f.ctx, 42, f.Name)
	check(t, err)
	if owner != f.ID {
		t.Fatal("退出清空了远端位置")
	}
}

// 归零时与新登记竞争，不能遗漏任何已接纳的 Actor 或 Task。
func TestNodeConcurrentClose(t *testing.T) {
	for range 24 {
		n := newLocal(t)
		var counts instanceCounts
		k, err := n.RegisterActorKind("role", 1, &counts)
		check(t, err)
		startLocal(t, n)
		activate(t, k, 1)
		start := make(chan struct{})
		var all sync.WaitGroup
		var started, finished atomic.Int32
		for i := range 16 {
			all.Go(func() {
				<-start
				if _, _, err := k.Activate(t.Context(), int64(i+2)); err != nil && err != ErrNodeShutdown {
					t.Error(err)
				}
				if err := n.Task(func() { finished.Add(1) }); err == nil {
					started.Add(1)
				} else if err != ErrNodeShutdown {
					t.Error(err)
				}
			})
		}
		for range 4 {
			all.Go(func() {
				<-start
				if err := n.Close(); err != nil {
					t.Error(err)
				}
			})
		}
		close(start)
		all.Wait()
		if n.State() != drpc.Shut || started.Load() != finished.Load() || counts.created.Load() != counts.removed.Load() {
			t.Fatal("关闭提前返回或重复移除")
		}
	}
}

func TestNodeStartupRollback(t *testing.T) {
	f := setup(t)
	occupied, err := net.Listen("tcp", f.MeshAddress)
	check(t, err)
	defer occupied.Close()
	f.MeshAddress = occupied.Addr().String()
	n := New(f.Options)
	check(t, n.RegisterService(&pb.Health_ServiceDesc, pb.UnimplementedHealthServer{}))
	if err = n.RegisterService(&pb.Health_ServiceDesc, pb.UnimplementedHealthServer{}); err != ErrIllegalOperation {
		t.Fatal("重复服务登记", err)
	}
	if err = n.Start(f.ctx); err == nil {
		t.Fatal("Mesh 端口冲突却启动成功")
	}
	check(t, n.Destroy())
	l, err := net.Listen("tcp", n.rpc.Addr())
	check(t, err)
	check(t, l.Close())
	for _, name := range []string{"node", "mesh"} {
		members, err := f.Registry.Services(f.ctx, name)
		check(t, err)
		if len(members) != 0 {
			t.Fatalf("回滚残留 %s 登记", name)
		}
	}
}
