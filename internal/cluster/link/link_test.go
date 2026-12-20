package link

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"github.com/ngnl47/tx/internal/transport/packet"
	"github.com/redis/go-redis/v9"
)

type fixture struct {
	ctx   context.Context
	r     *registry.Registry
	l     *locator.Locator
	codec *packet.Codec
	db    *redis.Client
}

func setup(t *testing.T) fixture {
	t.Helper()
	etcd, addr := os.Getenv("TX_DUE_REGISTRY_DEDICATED_ETCD"), os.Getenv("TX_LOCATOR_TEST_REDIS")
	if etcd == "" || addr == "" {
		t.Skip("需要专用 etcd 和 Redis")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	prefix := "tx-link-" + rand.Text()
	r, err := registry.Open([]string{etcd}, prefix)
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
	codec, err := packet.New(packet.Config{Order: binary.BigEndian, RouteBytes: 4, SeqBytes: 4, BufferBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	return fixture{ctx, r, l, codec, db}
}

func (f fixture) register(t *testing.T, kind, id, endpoint string) *registry.ServiceInstance {
	t.Helper()
	m := &registry.ServiceInstance{Name: kind, Kind: kind, ID: id, Alias: "game", State: "work", Endpoint: endpoint}
	if kind == "node" {
		m.Routes = []registry.Route{{ID: 1, Stateful: true}, {ID: 2, Internal: true}, {ID: 3}, {ID: 4, Authorized: true}}
		m.Events = []int{int(drpc.Disconnected)}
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

func handshake(t *testing.T, l net.Listener) (net.Conn, *bufio.Reader) {
	t.Helper()
	c, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(c)
	frame, err := drpc.Read(r)
	if err != nil || frame.Command != drpc.Handshake {
		t.Fatal("预期握手", err)
	}
	defer frame.Body.Release()
	return c, r
}

// 单次冷建立的总预算覆盖全部连接和重试。TCP 通但不回握手时不能每次重试都重置预算。
func TestColdDialBudget(t *testing.T) {
	f := setup(t)
	l := listen(t)
	f.register(t, "node", "a", "drpc://"+l.Addr().String())
	opts := ClientOptions(drpc.Gate, "gate", false)
	opts.ConnNum = 1
	opts.DialTimeout = 150 * time.Millisecond
	n, err := OpenNodes(f.ctx, f.r, f.l, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	done := make(chan error, 1)
	go func() { _, err := n.GetState(f.ctx, "a"); done <- err }()
	c, _ := handshake(t, l)
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("握手未被中断")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("握手超时后仍然在新一轮建连中等待")
	}
}

// 借用者取消只撤销本次等待。Link 关闭才中止共享握手。
func TestCloseDuringHandshake(t *testing.T) {
	f := setup(t)
	l := listen(t)
	f.register(t, "gate", "g", "drpc://"+l.Addr().String())
	opts := ClientOptions(drpc.Node, "game", true)
	opts.ConnNum = 1
	g, err := OpenGates(f.ctx, f.r, f.l, opts, f.codec)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	go func() { _, err := g.GetState(ctx, "g"); done <- err }()
	c, _ := handshake(t, l)
	cancel()
	if !errors.Is(<-done, context.Canceled) {
		t.Fatal("等待者未按上下文退出")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if _, err := g.GetState(f.ctx, "g"); !errors.Is(err, net.ErrClosed) && !errors.Is(err, context.Canceled) {
				t.Errorf("冷建立结果 %v", err)
			}
		})
	}
	for range 4 {
		wg.Go(func() { g.Close() })
	}
	wg.Wait()
	if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("握手仍在等待", err)
	}
	if _, err := g.GetState(f.ctx, "g"); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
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
	if err := f.l.BindNode(f.ctx, 42, "game", "b"); err != nil {
		t.Fatal(err)
	}
	member := f.register(t, "node", "a", "drpc://127.0.0.1:7001")
	var n *Nodes
	lookups := 0
	f.db.AddHook(onLookup(func() {
		lookups++
		updated := *member
		updated.ID, updated.Endpoint = "b", "drpc://127.0.0.1:7002"
		n.current.Store(snapshot([]*registry.ServiceInstance{&updated}))
	}))
	var err error
	n, err = OpenNodes(f.ctx, f.r, f.l, ClientOptions(drpc.Gate, "gate", false), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	n.update(key{42, "game"}, "gone", false)
	addr, err := n.endpoint(f.ctx, 42, 1)
	if err != nil || addr != "127.0.0.1:7002" || lookups != 1 {
		t.Fatal("重定位未使用最新名单", addr, err, lookups)
	}
}

func TestSharedConnectionSet(t *testing.T) {
	f := setup(t)
	l := listen(t)
	f.register(t, "node", "a", "drpc://"+l.Addr().String())
	n, err := OpenNodes(f.ctx, f.r, f.l, ClientOptions(drpc.Gate, "gate", true), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	clients := make(chan *drpc.Client, 12)
	for range cap(clients) {
		go func() {
			c, err := n.client(f.ctx, "a")
			if err != nil {
				t.Error(err)
			}
			clients <- c
		}()
	}
	var conns [5]net.Conn
	ack := drpc.EncodeStatus(drpc.Handshake, 1, drpc.OK)
	defer ack.Release()
	for i := range conns {
		c, _ := handshake(t, l)
		conns[i] = c
		select {
		case <-clients:
			t.Fatal("握手未完成就交出客户端")
		default:
		}
		if _, err := c.Write(ack.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	first := <-clients
	for range cap(clients) - 1 {
		if got := <-clients; got == nil || got != first {
			t.Fatal("并发首用未共享同一组连接")
		}
	}
	// 断开其中一条，收到重连握手后不回包。关闭必须同时中断它和其余四条已建立的连接。
	if err := conns[0].Close(); err != nil {
		t.Fatal(err)
	}
	conns[0], _ = handshake(t, l)
	n.Close()
	for _, c := range conns {
		if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("关闭后对端仍未断开", err)
		}
	}
}
