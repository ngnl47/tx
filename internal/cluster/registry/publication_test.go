package registry

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// 真实事务已经提交，客户端丢失回执。读回确认后，各实例仍须能独立注销自己的成员。
func TestPublishLostReplyKeepsIndependentOwners(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ns := "tx-publish-" + rand.Text()
	var dropped atomic.Bool
	loseReply := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := call(ctx, method, req, reply, cc, opts...)
		if err == nil && strings.HasSuffix(method, "/Txn") {
			dropped.Store(true)
			return errors.New("测试丢弃事务回执")
		}
		return err
	})
	raw := client(t)
	game := backend(t, client(t, loseReply), ns)
	pvp := backend(t, client(t), ns)
	batch := []Publication{
		{Registry: game, Members: []ServiceInstance{{Name: "node", ID: "game", State: "work"}, {Name: "mesh", ID: "game", State: "work"}}},
		{Registry: pvp, Members: []ServiceInstance{{Name: "node", ID: "pvp", State: "work"}}},
	}
	if err := Publish(ctx, batch); err != nil || !dropped.Load() {
		t.Fatalf("回执丢失后未确认公布 dropped=%v err=%v", dropped.Load(), err)
	}
	snapshot, err := raw.Get(ctx, "/"+ns+"/", clientv3.WithPrefix())
	if err != nil || len(snapshot.Kvs) != 3 {
		t.Fatalf("未同时读到全部登记 %v, %v", snapshot, err)
	}
	leases := make(map[int64]bool)
	for _, kv := range snapshot.Kvs {
		if kv.ModRevision != snapshot.Kvs[0].ModRevision || kv.Lease == 0 || leases[kv.Lease] {
			t.Fatalf("登记应同修订、独立租约 %v", snapshot.Kvs)
		}
		leases[kv.Lease] = true
	}
	for _, m := range batch[0].Members {
		if err := game.Deregister(ctx, &m); err != nil {
			t.Fatal(err)
		}
	}
	remaining, err := raw.Get(ctx, "/"+ns+"/", clientv3.WithPrefix())
	if err != nil || len(remaining.Kvs) != 1 || string(remaining.Kvs[0].Key) != pvp.prefix("node")+"pvp" {
		t.Fatalf("注销 Game 后应仅保留 Pvp %v, %v", remaining, err)
	}
}

// 末项与其他所有者冲突时，前项不可见。随后失败实例的回滚也不能误删冲突的旧登记。
func TestPublishConflictPreservesExistingMember(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ns := "tx-conflict-" + rand.Text()
	raw := client(t)
	existing := backend(t, raw, ns)
	if err := existing.Register(ctx, member("B", "busy")); err != nil {
		t.Fatal(err)
	}
	fresh := backend(t, client(t), ns)
	batch := []Publication{{Registry: fresh, Members: []ServiceInstance{*member("A", "work"), *member("B", "work")}}}
	if err := Publish(ctx, batch); err == nil {
		t.Fatal("重复成员被覆盖")
	}
	want := map[string]string{"B": "busy"}
	readBack(t, ctx, raw, ns, want)
	for _, m := range batch[0].Members {
		if err := fresh.Deregister(ctx, &m); err != nil {
			t.Fatal(err)
		}
	}
	readBack(t, ctx, raw, ns, want)
}

// 用真实的旧快照固定 Watch 滞后窗口。启动后主动输入可能早于本机 Watch 消费本次事务。
func TestPublishedInstanceVisibleBeforeWatchCatchesUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c := client(t)
	hold := &delayedWatch{Watcher: c.Watcher, release: make(chan struct{})}
	c.Watcher = hold
	r := backend(t, c, "tx-before-watch-"+rand.Text())
	w, err := r.Watch(ctx, "node")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	if members, err := w.Next(); err != nil || len(members) != 0 {
		t.Fatalf("初始快照 %v, %v", members, err)
	}
	m := ServiceInstance{Name: "node", ID: "local", State: "work"}
	if err := Publish(ctx, []Publication{{Registry: r, Members: []ServiceInstance{m}}}); err != nil {
		t.Fatal(err)
	}
	members, err := r.Services(ctx, "node")
	close(hold.release)
	if err != nil || len(members) != 1 || members[0].ID != m.ID {
		t.Fatalf("本机未读到刚公布的成员 %v, %v", members, err)
	}
	if got := next(t, ctx, w); got[m.ID] != "work" {
		t.Fatalf("Watch 未追上 %v", got)
	}
}

type delayedWatch struct {
	clientv3.Watcher
	release chan struct{}
}

func (w *delayedWatch) Watch(ctx context.Context, key string, options ...clientv3.OpOption) clientv3.WatchChan {
	select {
	case <-w.release:
		return w.Watcher.Watch(ctx, key, options...)
	case <-ctx.Done():
		return nil
	}
}
