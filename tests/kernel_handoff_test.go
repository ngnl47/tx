package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/etcd"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/actor"
	"github.com/ngnl47/tx/modules/actor/location"
	"github.com/ngnl47/tx/modules/cluster"
	controlpb "github.com/ngnl47/tx/modules/control/pb"
	"github.com/ngnl47/tx/modules/discovery"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/server"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// 父进程只做控制与独立取证。同一测试制品先后启动两代 Game，二者不共享内存或连接。
func TestKernelDrainedTakeover(t *testing.T) {
	if ns := os.Getenv("TX_HANDOFF_CHILD"); strings.HasPrefix(ns, "tx-handoff-") {
		runHandoffGame(t, ns)
		return
	}
	t.Run("Stop", func(t *testing.T) { checkTakeover(t, false) })
	t.Run("Kill", func(t *testing.T) { checkTakeover(t, true) })
}

func checkTakeover(t *testing.T, kill bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ns := "tx-handoff-" + rand.Text()
	cfg := kernelConfig(t, ns)
	cfg.Cluster.DirectoryPrefix = "/" + ns + "/discovery/instances"
	host, err := cfg.Cluster.Open(ctx)
	check(err)
	t.Cleanup(func() { check(host.Close()) })
	client, err := etcd.New(ctx, etcd.Config{Endpoints: cfg.Cluster.Endpoints, DialTimeout: 2 * time.Second})
	check(err)
	t.Cleanup(func() { check(client.Close()) })
	positions := kernelRedis(t, cfg.Cluster.RedisURL)
	positionKeys := []string{ns + ":locate:user:1001:node"}
	data := commitRedis(t)
	idx := commitKeys(t, data, ns, ns+":Role:{1001}")
	t.Cleanup(func() {
		check(data.Del(context.Background(), ns+":snapshot", ns+":dirty:v1:cursor").Err())
		check(positions.Del(context.Background(), positionKeys...).Err())
	})
	role, _, cold := indexedMongoRoot(t, ns)
	queue := kernelRedis(t, cfg.Storage.Redis.Stores["fusion"])
	bucket := testSaveBucket(t, queue, ns+":save", 0, 1)
	// 只读 etcd 权威记录。注销前后都核对，排除根本没登记以及 Watch 缓存滞后。
	members := func(nid string) {
		t.Helper()
		prefix := "/" + ns + "/discovery/instances/"
		instances, e := client.Snapshot(ctx, prefix)
		check(e)
		nodes, e := host.Members(ctx, cluster.Node)
		check(e)
		if nid == "" {
			if len(instances.Values) != 0 || len(nodes) != 0 {
				t.Fatalf("交接后仍有登记，实例 %d，单向接收 %d", len(instances.Values), len(nodes))
			}
			return
		}
		positionKeys = append(positionKeys, ns+"/normal-exits/"+nid)
		if len(instances.Values) != 1 || len(nodes) != 1 || nodes[0].ID != nid {
			t.Fatalf("登记不完整，实例 %d，单向接收 %v，期望 %s", len(instances.Values), nodes, nid)
		}
		id := strings.TrimPrefix(instances.Values[0].Key, prefix)
		if id != nid {
			t.Fatalf("服务实例 %s 与通信成员 %s 不匹配", id, nid)
		}
		bound, e := host.Locator.LocateNode(ctx, 1001, "game")
		check(e)
		if bound != nid {
			t.Fatalf("归属 %s，期望 %s", bound, nid)
		}
	}
	old := startHandoffGame(t, ctx, ns, role.spec.Mongo.Collection, "")
	members(old.nid)
	conn, err := grpc.NewClient(old.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	control := controlpb.NewLifecycleServiceClient(conn)
	_, err = control.Drain(ctx, &controlpb.Empty{})
	check(err)
	result, err := control.WaitDrained(ctx, &controlpb.Empty{})
	if err != nil || result.GetState() != controlpb.LifecycleState_LIFECYCLE_STATE_DRAINED {
		t.Fatalf("未确认交接 %v %v", result, err)
	}
	// 确认和 Kill 之间不再查询状态、等待或通知旧宿主。
	if kill {
		check(old.cmd.Process.Kill())
		err = old.cmd.Wait()
		if err == nil || old.cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("旧进程没有被立即终止 %v", err)
		}
	} else {
		old.stop(t)
	}
	members("")
	confirmed, err := host.Confirmed(ctx, old.nid)
	check(err)
	bound, err := host.Locator.LocateNode(ctx, 1001, "game")
	check(err)
	snap, err := data.HGetAll(ctx, ns+":snapshot").Result()
	check(err)
	wantStop := old.nid
	if kill {
		wantStop = ""
	}
	if !confirmed || bound != old.nid || snap["flush"] != old.nid || snap["stop"] != wantStop {
		t.Fatalf("旧代交接不完整 confirmed=%v owner=%s snapshot=%v", confirmed, bound, snap)
	}
	hot := fusionStore(t, txgoredis.NewClient(data), ns)
	doc, rev, err := hot.Load(ctx, role.spec, role.key)
	check(err)
	dirty, err := data.ZCard(ctx, idx).Result()
	check(err)
	pending, err := queue.ZCard(ctx, bucket+"due").Result()
	check(err)
	_, found, err := cold.LoadDocument(ctx, role.spec, role.key)
	check(err)
	if rev == "" || doc["name"] != old.nid || dirty != 1 || pending != 1 || found {
		t.Fatalf("没有独立可验证的遗留任务 rev=%q dirty=%d due=%d cold=%v", rev, dirty, pending, found)
	}

	next := startHandoffGame(t, ctx, ns, role.spec.Mongo.Collection, old.nid)
	if next.nid == old.nid {
		t.Fatal("新旧实例身份相同")
	}
	members(next.nid)
	// 只等待新宿主自己的调度器领取原 Save，不手工推进时间、修改排期或调用 RunOnce。
	for {
		left, e := queue.Exists(ctx, testSaveKeys(bucket)...).Result()
		check(e)
		if left == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("新实例未结算遗留 Save")
		case <-time.After(25 * time.Millisecond):
		}
	}
	saved, found, err := cold.LoadDocument(ctx, role.spec, role.key)
	check(err)
	dirty, err = data.ZCard(ctx, idx).Result()
	check(err)
	_, after, err := hot.Load(ctx, role.spec, role.key)
	check(err)
	if !found || saved["name"] != doc["name"] || dirty != 0 || after != rev {
		t.Fatalf("新进程恢复结果错误 Mongo=%v dirty=%d revision=%s→%s", saved, dirty, rev, after)
	}
	next.stop(t)
	members("")
	t.Logf("接管 %s → %s，旧代 Stop=%t，原修订 %s，MongoDB 已读回，Dirty 与 Save 已清", old.nid, next.nid, !kill, rev)
}

type handoffGame struct {
	cmd       *exec.Cmd
	stopInput io.WriteCloser
	addr, nid string
}

func (g *handoffGame) stop(t *testing.T) {
	t.Helper()
	if err := g.stopInput.Close(); err != nil {
		t.Fatal(err)
	}
	if err := g.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

func startHandoffGame(t *testing.T, ctx context.Context, ns, collection, previous string) *handoffGame {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKernelDrainedTakeover$", "-test.timeout=30s")
	// 被直接终止的进程不能依赖测试框架退出时的 race 汇总。
	cmd.Env = append(os.Environ(), "GORACE="+os.Getenv("GORACE")+" halt_on_error=1",
		"TX_HANDOFF_CHILD="+ns, "TX_HANDOFF_PREVIOUS="+previous, "TX_HANDOFF_COLLECTION="+collection)
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	ready, notify, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer ready.Close()
	cmd.ExtraFiles = []*os.File{notify}
	input, err := cmd.StdinPipe()
	if err == nil {
		err = cmd.Start()
	}
	_ = notify.Close()
	if err != nil {
		t.Fatal(err)
	}
	g := &handoffGame{cmd: cmd, stopInput: input}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Log(log.String())
		}
	})
	if _, err = fmt.Fscanln(ready, &g.nid, &g.addr); err != nil {
		t.Fatal("子进程未完成角色调用", err)
	}
	return g
}

// 只有旧代创建角色。新代必须通过正式归属解析和 Actor 方法，读回上一代的数据。
func runHandoffGame(t *testing.T, ns string) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	previous := os.Getenv("TX_HANDOFF_PREVIOUS")
	cfg := kernelConfig(t, ns)
	cfg.Discovery.Etcd = discovery.EtcdConfig{Endpoints: cfg.Cluster.Endpoints, Prefix: "/" + ns + "/discovery", LeaseTTL: time.Minute}
	cfg.Runtime.Scheduler.PollInterval = 25 * time.Millisecond
	role := fusionRoot(ns, "Role", 1001)
	role.spec.Mongo.Collection = os.Getenv("TX_HANDOFF_COLLECTION")
	role.spec.Storage.DelaySave.Duration = 3 * time.Second
	types := meta.NewRegistry()
	check(types.RegisterType(role.spec))
	s := &kernelService{}
	var kind *actor.Kind
	var data redis.Cmdable
	var directory location.Discovery
	s.init = func(ctx context.Context) error {
		// 只有跨进程接管用例声明了 Discovery，独立宿主沿用自己的成员目录。
		directory = server.ServiceContext(ctx).CModDiscovery().(location.Discovery)
		var err error
		data, err = s.CMods.Redis.Clients().Client("main")
		if err != nil {
			return err
		}
		kind, err = s.CMods.ActorRuntime.RegisterActorKind("role", 1, nil)
		if err != nil {
			return err
		}
		return kind.AddMethod(1, func(c actor.Context, _ any) ([]byte, error) {
			if previous == "" {
				role.values[changeFieldName] = s.CMods.ActorRuntime.ID()
				return nil, s.CMods.Procedure.Call(c.Context(), entityProcedure(func(tx *txn.Tx) error {
					return txn.Create(tx.Context(), &kernelRoot{&persistentNewRoot{&fusionProcedureStore{storageIntegrationStore: role}}})
				}))
			}
			snapshot, err := data.HGet(c.Context(), ns+":snapshot", "flush").Result()
			if err != nil || snapshot != previous {
				return nil, fmt.Errorf("新代读取旧代最终快照失败 %q %v", snapshot, err)
			}
			doc, found, err := s.CMods.Fusion.FusionReader().LoadDocument(c.Context(), role.spec, role.key)
			if err != nil {
				return nil, err
			}
			if !found || doc["name"] != previous {
				return nil, fmt.Errorf("新代读取角色失败 %v", doc)
			}
			return nil, nil
		})
	}
	s.flush = func(ctx context.Context) error {
		return data.HSet(ctx, ns+":snapshot", "flush", s.CMods.ActorRuntime.ID()).Err()
	}
	s.stop = func(ctx context.Context) error {
		return data.HSet(ctx, ns+":snapshot", "stop", s.CMods.ActorRuntime.ID()).Err()
	}
	app := kernelGame(t, cfg, types, s, cmod.Require("discovery"), cmod.Require("rpc"))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	addr := listener.Addr().String()
	check(listener.Close())
	check(app.Start(ctx, server.RunOptions{Services: []string{"game"}, ControlListen: addr, RPCListen: "127.0.0.1:0"}))
	bound, err := s.CMods.Locator.LocateNode(ctx, 1001, "game")
	check(err)
	if bound != previous {
		t.Fatalf("预期保留原归属 %q，实际 %q", previous, bound)
	}
	owner, err := s.CMods.Locator.Authority(directory).Resolve(ctx, 1001, "game", true)
	check(err)
	if owner != s.CMods.ActorRuntime.ID() {
		t.Fatalf("角色未接管 %q", owner)
	}
	a, _, err := kind.Activate(ctx, 1001)
	check(err)
	done := make(chan actor.Result, 1)
	check(a.Submit(ctx, 1001, 1, nil, func(out actor.Result) { done <- out }))
	result := <-done
	if result.State != actor.Returned || result.Err != nil {
		t.Fatal("角色执行失败", result)
	}
	// 独立管道只通知父进程何时可以发送控制请求，不能用它确认 Drained。
	notify := os.NewFile(3, "ready")
	_, err = fmt.Fprintln(notify, owner, addr)
	check(err)
	check(notify.Close())
	_, err = io.Copy(io.Discard, os.Stdin)
	check(err)
	check(app.Stop(ctx))
}
