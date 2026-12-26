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

	txetcd "github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/protocol/bon"
	"github.com/redis/go-redis/v9"
)

func newLocal(_ *testing.T) *Node {
	return New(Options{ID: "node", Name: "game"})
}

func startLocal(t *testing.T, n *Node) {
	check(t, n.Engine.Open(t.Context()))
	n.prepared.Store(true) // 只模拟已就绪的本地分派，不创建网络资源。
	t.Cleanup(func() { check(t, n.Close()) })
}

func localKind(t *testing.T, n *Node, name string, capacity int, fn actorruntime.ActorHandler) *actorruntime.ActorKind {
	t.Helper()
	k, err := n.RegisterActorKind(name, capacity, nil)
	check(t, err)
	check(t, k.AddMethod(1, fn))
	return k
}

func activate(t *testing.T, k *actorruntime.ActorKind, id int64) *actorruntime.Actor {
	t.Helper()
	a, fresh, err := k.Activate(t.Context(), id)
	check(t, err)
	if !fresh {
		t.Fatalf("实体 %d 未新建实例", id)
	}
	return a
}

type instanceCounts struct{ created, removed atomic.Int32 }

func (c *instanceCounts) Activated() { c.created.Add(1) }
func (c *instanceCounts) Removed()   { c.removed.Add(1) }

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
	db        *redis.Client
}

func setup(t *testing.T) *fixture {
	t.Helper()
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	ns := "tx-node-" + rand.Text()
	r, err := membership.Open([]string{etcd}, ns)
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
	return &fixture{ctx: ctx, namespace: ns, db: db, Options: Options{ID: "game-1", Name: "game", Address: "127.0.0.1:0", Members: r, Locator: l, Codec: testCodec(t), Unmarshal: bon.Unmarshal}}
}

func testCodec(t *testing.T) *packet.Codec {
	t.Helper()
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 4096})
	check(t, err)
	return codec
}

// 监听准备期间端口已独占，未公布的回滚不依赖 Serve 或正常退出证明。
func TestPrepareRollbackReleasesListener(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	check(t, n.Prepare(f.ctx))
	t.Cleanup(func() { check(t, n.Destroy()) })
	addr := n.listener.Addr()
	if l, err := net.Listen("tcp", addr); err == nil {
		l.Close()
		t.Fatalf("未占用监听端口 %s", addr)
	}
	check(t, n.Destroy())
	l, err := net.Listen("tcp", addr)
	check(t, err)
	check(t, l.Close())
}

// 使用独立读取方，避免用本地 Watch 缓存代替成员注销证明。
func TestNodeDeregisterBeforeDestroy(t *testing.T) {
	f := setup(t)
	reader, err := membership.Open([]string{os.Getenv("TX_REGISTRY_DEDICATED_ETCD")}, f.namespace)
	check(t, err)
	defer reader.Close()
	n := New(f.Options)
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
		members, err := reader.Services(f.ctx, "node")
		check(t, err)
		if state == "" {
			if len(members) != 0 {
				t.Fatalf("残留登记 %v", members)
			}
		} else if len(members) != 1 || members[0].State != state || members[0].Endpoint == "" {
			t.Fatalf("服务实例缺少端点或状态有误 %v，期望 %q", members, state)
		}
	}
	checkMembers(membership.Hang.String())
	check(t, n.Deregister(f.ctx))
	checkMembers("")
	check(t, f.Members.Register(f.ctx, &membership.Member{Name: "node", ID: f.ID, Endpoint: "oneway://new:1234", State: membership.Work.String()}))
	check(t, n.Destroy())
	checkMembers(membership.Work.String())
}

// 联合登记归发现租约所有，销毁执行资源无权提前删除登记。
func TestDestroyPreservesSharedRegistration(t *testing.T) {
	f := setup(t)
	cfg := discovery.EtcdConfig{Endpoints: []string{os.Getenv("TX_REGISTRY_DEDICATED_ETCD")}, Prefix: "/" + f.namespace, LeaseTTL: 5 * time.Second}
	client, err := txetcd.New(f.ctx, txetcd.Config{Endpoints: cfg.Endpoints})
	check(t, err)
	defer client.Close()
	rt, err := discovery.NewRuntimeWithClient(f.ctx, client, cfg, "game", discovery.Instance{Services: []string{"game"}, Status: discovery.StatusStarting})
	check(t, err)
	defer rt.Close(f.ctx)
	check(t, rt.Directory().Replace([]discovery.Instance{rt.Instance()}))
	f.Members = rt.Membership()
	defer f.Members.Close()
	n := New(f.Options)
	check(t, n.Prepare(f.ctx))
	defer n.Destroy()
	_, _, err = rt.Publish(f.ctx, []discovery.Publication{{
		Instance: discovery.Instance{ID: f.ID, ProcessID: rt.Identity().InstanceID, Services: []string{"game"}, EntityHost: true},
		Member:   f.Members.Prepared(),
	}})
	check(t, err)
	f.Members.Adopt()
	check(t, n.Destroy())
	d, err := discovery.ReadDirectory(f.ctx, client, cfg.Prefix+"/instances")
	check(t, err)
	if item, found := d.LookupInstance(f.ID); !found || item.ProcessID != rt.Identity().InstanceID {
		t.Fatal("关闭执行资源时提前撤销了进程租约的登记")
	}
}

// 归属仍由本实例持有，但没有执行工作时无需先解绑才能退出。
func TestNodeBindingDoesNotDelayClose(t *testing.T) {
	f := setup(t)
	n := New(f.Options)
	check(t, n.Start(f.ctx))
	t.Cleanup(func() { check(t, n.Destroy()) })
	for _, want := range []bool{true, false} {
		if created, err := bindingsFor(n).BindLocal(f.ctx, 42); err != nil || created != want {
			t.Fatalf("本次新建=%v，期望 %v，错误 %v", created, want, err)
		}
	}
	check(t, n.Quiesce())
	if n.State() != membership.Shut {
		t.Fatal("只有归属记录却仍在等待退出", n.State())
	}
	wait(t, n.Done())
	check(t, n.Close())
	owner, err := f.Locator.LocateNode(f.ctx, 42, f.Name)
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
		if n.State() != membership.Shut || started.Load() != finished.Load() || counts.created.Load() != counts.removed.Load() {
			t.Fatal("关闭提前返回或重复移除")
		}
	}
}

func TestNodeStartupRollback(t *testing.T) {
	f := setup(t)
	occupied, err := net.Listen("tcp", f.Address)
	check(t, err)
	defer occupied.Close()
	f.Address = occupied.Addr().String()
	n := New(f.Options)
	if err = n.Start(f.ctx); err == nil {
		t.Fatal("单向监听端口冲突却启动成功")
	}
	check(t, n.Destroy())
	members, err := f.Members.Services(f.ctx, "node")
	check(t, err)
	if len(members) != 0 {
		t.Fatal("回滚残留 Node 登记", members)
	}
}
