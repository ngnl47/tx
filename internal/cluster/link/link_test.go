package link

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/gatecmd/gatecmdtest"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/redis/go-redis/v9"
)

type fixture struct {
	ctx      context.Context
	r        *membership.Handle
	l        *locator.Locator
	codec    *packet.Codec
	db       *redis.Client
	prefix   string
	commands *gatecmdtest.Fixture
}

func setup(t *testing.T) fixture {
	t.Helper()
	etcd, addr := os.Getenv("TX_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	prefix := "tx-link-" + rand.Text()
	r, err := membership.Open([]string{etcd}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	t.Cleanup(func() {
		defer db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := db.Del(ctx, prefix+":locate:user:42:node", prefix+":locate:user:42:gate").Err(); err != nil {
			t.Error(err)
		}
	})
	l := locator.New(ctx, db, prefix)
	t.Cleanup(func() { l.Close() })
	codec, err := packet.NewClientCodec(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{ctx, r, l, codec, db, prefix, gatecmdtest.New(t)}
}

func (f fixture) register(t *testing.T, kind, id, endpoint string) *membership.Member {
	t.Helper()
	m := &membership.Member{Name: kind, Kind: kind, ID: id, Alias: "game", State: "work", Endpoint: endpoint}
	if kind == "node" {
		m.Routes = []membership.Route{{ID: 1, Stateful: true}, {ID: 2, Internal: true}, {ID: 3}, {ID: 4, Authorized: true}}
		m.Events = []int{int(oneway.Disconnected)}
	}
	if err := f.r.Register(f.ctx, m); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := f.r.Deregister(ctx, m); err != nil {
			t.Error(err)
		}
	})
	return m
}

func (f fixture) wait(t *testing.T, check func() bool) {
	t.Helper()
	for !check() {
		select {
		case <-f.ctx.Done():
			t.Fatal("等待成员或绑定更新超时")
		case <-time.After(time.Millisecond):
		}
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	l.(*net.TCPListener).SetDeadline(time.Now().Add(5 * time.Second))
	return l
}

func accept(t *testing.T, l net.Listener) net.Conn {
	t.Helper()
	c, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err = c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func (f fixture) options(id string, direction oneway.Direction) Options {
	return Options{ID: id, Direction: direction, Codec: f.codec}
}

// 首次提交不等握手，取消提交者上下文不撤回队列。Link 收尾必须中断未完成的握手。
func TestCloseDuringHandshake(t *testing.T) {
	f := setup(t)
	l := listen(t)
	f.register(t, "gate", "g", "oneway://"+l.Addr().String())
	g, err := OpenGates(f.ctx, f.r, f.l, f.options("game", oneway.NodeToGate), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	target := Target{Kind: oneway.Conn, GID: "g", ID: 42}
	push := func(ctx context.Context) error { return g.Push(ctx, target, Message{Route: 1}, false, false) }
	if err = push(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	c := accept(t, l)
	r := bufio.NewReader(c)
	if _, err = r.Peek(1); err != nil {
		t.Fatal("调用者取消中断了本代握手", err)
	}
	for range 12 {
		if err := push(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { g.Close() })
	}
	wg.Wait()
	if _, err := r.WriteTo(io.Discard); errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("关闭后仍在等待握手", err)
	}
	if err = push(f.ctx); !errors.Is(err, net.ErrClosed) {
		t.Fatal("关闭后仍可提交", err)
	}
	if _, err := f.r.Services(f.ctx, "gate"); err != nil {
		t.Fatal("误关登记资源", err)
	}
	w, err := f.l.Watch(f.ctx, "gate")
	if err != nil {
		t.Fatal("误关定位器", err)
	}
	w.Stop()
}

// 模拟 Redis 返回重定位结果的同时，成员观察者已发布新端点。
type onLookup func()

func (f onLookup) DialHook(next redis.DialHook) redis.DialHook { return next }

func (f onLookup) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (f onLookup) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "hget" {
			f()
		}
		return err
	}
}

func TestRouteChangeDuringLookup(t *testing.T) {
	f := setup(t)
	if err := f.l.BindNode(f.ctx, 42, "game", "gone"); err != nil {
		t.Fatal(err)
	}
	member := f.register(t, "node", "a", "oneway://127.0.0.1:7001")
	var n *Nodes
	lookups := 0
	var err error
	n, err = OpenNodes(f.ctx, f.r, f.l, f.options("gate", oneway.GateToNode))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if id, err := n.LocateNode(f.ctx, 42, "game"); err != nil || id != "gone" {
		t.Fatal(id, err)
	}
	// 模拟漏收换绑通知。保留旧缓存，首包必须主动查到新主。
	if err := f.db.HSet(f.ctx, f.prefix+":locate:user:42:node", "game", "b").Err(); err != nil {
		t.Fatal(err)
	}
	f.db.AddHook(onLookup(func() {
		lookups++
		updated := *member
		updated.ID, updated.Endpoint = "b", "oneway://127.0.0.1:7002"
		n.updateMembers([]*membership.Member{&updated})
	}))
	target, err := n.endpoint(f.ctx, 42, 1)
	if err != nil || target == nil || target != n.current.Load().byID["b"] || lookups != 1 {
		t.Fatal("重定位未使用最新名单", target, err, lookups)
	}
}

func TestSharedConnectionSet(t *testing.T) {
	f := setup(t)
	l := listen(t)
	f.register(t, "node", "a", "oneway://"+l.Addr().String())
	opts := f.options("gate", oneway.GateToNode)
	opts.Connections = 5
	n, err := OpenNodes(f.ctx, f.r, f.l, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	// 同一 CID 的并发首投只占一个槽。只应答一次握手就必须能读全所有消息。
	var wg sync.WaitGroup
	const count = 12
	for range count {
		wg.Go(func() {
			if err := n.Trigger(f.ctx, oneway.Disconnected, 32, 42); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	c := accept(t, l)
	source, dir, err := oneway.ServerHandshake(f.ctx, c, oneway.NodeReceiver, "a")
	if err != nil || source != "gate" || dir != oneway.GateToNode {
		t.Fatal(source, dir, err)
	}
	r := bufio.NewReader(c)
	for range count {
		got, err := oneway.ReadFrame(r, dir, f.codec)
		if err != nil || got.Cmd != oneway.Trigger || got.CID != 32 || got.UID != 42 || got.Event != oneway.Disconnected {
			t.Fatal(got, err)
		}
	}
	n.Close()
	if _, err := r.ReadByte(); err != io.EOF {
		t.Fatal("关闭后对端仍未断开", err)
	}
}
