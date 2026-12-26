package location

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/redis/go-redis/v9"
)

// 登录准备与内部调用同时竞争。旧实例必须摘除且已确认退出才允许重新绑定。
func TestLinkOwnership(t *testing.T) {
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要独占 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	prefix := "tx-link-owner-" + rand.Text()
	r, err := membership.Open([]string{etcd}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	defer db.Close()
	exitKey := prefix + "/normal-exits/"
	defer db.Del(ctx, prefix+":locate:user:42:node", exitKey+"a", exitKey+"b")
	l := locator.New(ctx, db, prefix)
	defer l.Close()
	exits := NewRedisExits(db, exitKey)
	members := map[string]*membership.Member{}
	for _, id := range []string{"a", "b"} {
		m := &membership.Member{ID: id, Name: "node", Kind: "node", EntityHost: true, State: "work", Alias: "game", Endpoint: "oneway://127.0.0.1:1"}
		members[id] = m
		if err = r.Register(ctx, m); err != nil {
			t.Fatal(err)
		}
		defer r.Deregister(ctx, m)
	}
	codec, err := packet.NewClientCodec(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	n, err := link.OpenNodes(ctx, r, l, link.Options{ID: "caller", Direction: oneway.NodeToNode, Codec: codec, Connections: oneway.DefaultConnections})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	a := Authority{Bindings: l, Discovery: r, Exits: exits}
	local := Resources{Bindings: l, View: n, Discovery: r, Exits: exits}
	compete := func() string {
		t.Helper()
		start := make(chan struct{})
		var wg sync.WaitGroup
		var owners [16]string
		for i := range owners {
			wg.Go(func() {
				<-start
				resolve := a.Resolve
				if i%2 == 1 {
					resolve = local.Resolve
				}
				id, err := resolve(ctx, 42, "game", true)
				if err != nil {
					t.Error(err)
				}
				owners[i] = id
			})
		}
		close(start)
		wg.Wait()
		actual, err := l.LocateNode(ctx, 42, "game")
		if err != nil || members[actual] == nil {
			t.Fatal(actual, err)
		}
		for _, id := range owners {
			if id != actual {
				t.Fatal("归属分歧", owners, actual)
			}
		}
		return actual
	}
	old := compete()
	if err = r.Deregister(ctx, members[old]); err != nil {
		t.Fatal(err)
	}
	for n.HasNode(old) {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for _, resolve := range []func(context.Context, int64, string, bool) (string, error){a.Resolve, local.Resolve} {
		if _, err := resolve(ctx, 42, "game", true); !errors.Is(err, link.ErrNotFoundEndpoint) {
			t.Fatal("缺少退出确认仍允许改派", err)
		}
	}
	if err = exits.Confirm(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, err = local.Resolve(ctx, 42, "game", false); !errors.Is(err, link.ErrNotFoundUserLocation) {
		t.Fatal(err)
	}
	if id, err := l.LocateNode(ctx, 42, "game"); err != nil || id != old {
		t.Fatal("探测改写了权威绑定", id, err)
	}
	winner := compete()
	if winner == old {
		t.Fatal("重新分配到了已退出节点")
	}
	if err = l.UnbindNode(ctx, 42, "game", old); err != nil {
		t.Fatal(err)
	}
	if id, err := l.LocateNode(ctx, 42, "game"); err != nil || id != winner {
		t.Fatal("迟到解绑删除了新记录", id, err)
	}
	if id, err := n.LocateNode(ctx, 42, "game"); err != nil || id != winner {
		t.Fatal("本地视图未保留新位置", id, err)
	}
}
