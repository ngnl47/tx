package rpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/transport/grpctarget"
	"github.com/ngnl47/tx/modules/discovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type clientPeer struct {
	discovery.Instance
	stop     func()
	calls    atomic.Int32
	rejected atomic.Int32
}

func listenPeer(t *testing.T, id, addr string, handler func(context.Context) error) *clientPeer {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	p := &clientPeer{Instance: discovery.Instance{
		ID: id, Endpoint: ln.Addr().String(), Services: []string{"test"}, Status: discovery.StatusRunning,
	}}
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if !grpctarget.Matches(ctx, id) {
			p.rejected.Add(1)
			return nil, status.Error(codes.Unavailable, "目标实例不匹配")
		}
		p.calls.Add(1)
		if handler != nil {
			if err := handler(ctx); err != nil {
				return nil, err
			}
		}
		return next(ctx, req)
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(ln)
	}()
	p.stop = sync.OnceFunc(func() { server.Stop(); <-done })
	t.Cleanup(p.stop)
	return p
}

func publishPeers(t *testing.T, d *discovery.ServiceDirectory, peers ...*clientPeer) {
	t.Helper()
	rows := make([]discovery.Instance, len(peers))
	for i, p := range peers {
		rows[i] = p.Instance
	}
	if err := d.Replace(rows); err != nil {
		t.Fatal(err)
	}
}

func clientScope(t *testing.T, d *discovery.ServiceDirectory, opts ...grpc.DialOption) (context.Context, *ClientPool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	p := NewClient(d, opts...)
	t.Cleanup(func() {
		cancel()
		wait, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := p.Close(wait); err != nil {
			t.Error(err)
		}
	})
	return ctx, p
}

func checkPeer(ctx context.Context, target grpc.ClientConnInterface) error {
	_, err := healthpb.NewHealthClient(target).Check(ctx, &healthpb.HealthCheckRequest{})
	return err
}

func waitClientEvent(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func waitClientState(t *testing.T, ctx context.Context, conn *grpc.ClientConn, want connectivity.State) {
	t.Helper()
	for state := conn.GetState(); state != want; state = conn.GetState() {
		if !conn.WaitForStateChange(ctx, state) {
			t.Fatalf("连接状态 %s，未到 %s", state, want)
		}
	}
}

func TestClientColdCallsAndDirectory(t *testing.T) {
	d := discovery.NewServiceDirectory()
	a := listenPeer(t, "a", "127.0.0.1:0", nil)
	b := listenPeer(t, "b", "127.0.0.1:0", nil)
	publishPeers(t, d, a, b)
	ctx, pool := clientScope(t, d)
	client := pool.Client()
	target := client.Target(a.ID)
	for _, v := range []any{client, target} {
		if _, ok := v.(interface{ Close(context.Context) error }); ok {
			t.Fatal("借用者取得池关闭权限")
		}
		if _, ok := v.(interface{ Close() error }); ok {
			t.Fatal("借用者取得连接关闭权限")
		}
	}
	if _, err := target.NewStream(ctx, nil, ""); status.Code(err) != codes.Unimplemented {
		t.Fatal("不支持流式调用", err)
	}
	if err := checkPeer(ctx, client.Target(a.Endpoint)); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatal("裸地址不应绕过目录", err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var builds atomic.Int32
	var first *grpc.ClientConn
	open := pool.open
	pool.open = func(addr string) (*grpc.ClientConn, error) {
		if addr != a.Endpoint || builds.Add(1) != 1 {
			return open(addr)
		}
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		conn, err := open(addr)
		first = conn
		return conn, err
	}
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			if err := checkPeer(ctx, target); err != nil {
				t.Error(err)
			}
		})
	}
	waitClientEvent(t, ctx, entered)
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := checkPeer(short, target); !errors.Is(err, context.DeadlineExceeded) || !IsNotSent(err) {
		t.Error("冷建等待未按调用期限结束", err)
	}
	if err := checkPeer(ctx, client.Target(b.ID)); err != nil {
		t.Error("慢目标影响了其他目标", err)
	}
	close(release)
	wg.Wait()
	if builds.Load() != 1 || a.calls.Load() != 24 {
		t.Fatalf("目标构造 %d 次，执行 %d 次", builds.Load(), a.calls.Load())
	}
	d.Invalidate()
	if err := checkPeer(ctx, target); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatal("目录失效时仍允许借用", err)
	}
	for _, state := range []discovery.Status{discovery.StatusDraining, discovery.StatusStopping, discovery.StatusRunning} {
		a.Status = state
		publishPeers(t, d, a)
		if err := checkPeer(ctx, target); err != nil || builds.Load() != 1 {
			t.Fatal("目录失效或状态变化误判为注销", err)
		}
	}
	publishPeers(t, d)
	waitClientState(t, ctx, first, connectivity.Shutdown)
}

func TestClientRetireWithPendingResponse(t *testing.T) {
	d := discovery.NewServiceDirectory()
	entered, release := make(chan struct{}), make(chan struct{})
	old := listenPeer(t, "game", "127.0.0.1:0", func(ctx context.Context) error {
		close(entered)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	})
	publishPeers(t, d, old)
	ctx, pool := clientScope(t, d)
	target := pool.Client().Target(old.ID)
	done := make(chan error, 1)
	go func() { done <- checkPeer(ctx, target) }()
	waitClientEvent(t, ctx, entered)
	// 同一实例更换地址。复用原 Target 也必须使用新端点。
	next := listenPeer(t, old.ID, "127.0.0.1:0", nil)
	publishPeers(t, d, next)
	if err := checkPeer(ctx, target); err != nil || next.calls.Load() != 1 {
		t.Fatal("新地址调用失败", err)
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := pool.Drain(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("排水未等已摘除的旧代", err)
	}
	if err := checkPeer(ctx, target); !errors.Is(err, ErrClientClosed) {
		t.Fatal("关闭后仍可借用", err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := pool.Drain(ctx); err != nil {
			t.Error(err)
		}
	})
	for range 4 {
		wg.Go(func() {
			if err := pool.Close(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	close(release)
	if err := <-done; err != nil || old.calls.Load() != 1 {
		t.Fatal("在途响应被截断或调用被重投", err)
	}
	wg.Wait()
}

func TestClientDrainRetainsConnectionUntilClose(t *testing.T) {
	d := discovery.NewServiceDirectory()
	peer := listenPeer(t, "game", "127.0.0.1:0", nil)
	publishPeers(t, d, peer)
	received := make(chan *grpc.ClientConn, 1)
	release := make(chan struct{})
	ctx, pool := clientScope(t, d, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, in, out any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := invoke(ctx, method, in, out, cc, opts...); err != nil {
			return err
		}
		received <- cc
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	target := pool.Client().Target(peer.ID)
	done := make(chan error, 1)
	go func() { done <- checkPeer(ctx, target) }()
	var conn *grpc.ClientConn
	select {
	case conn = <-received:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// 已收到响应但调用拦截器尚未返回，借用仍有效。
	expired, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := pool.Drain(expired); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("排水提前完成", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := pool.Drain(ctx); err != nil || conn.GetState() != connectivity.Ready {
		t.Fatal("业务排水提前释放了物理连接", err, conn.GetState())
	}
	if err := pool.Close(ctx); err != nil || conn.GetState() != connectivity.Shutdown {
		t.Fatal("物理关闭后连接仍存活", err, conn.GetState())
	}
}

func TestClientSameAddressReplacement(t *testing.T) {
	d := discovery.NewServiceDirectory()
	old := listenPeer(t, "old", "127.0.0.1:0", nil)
	publishPeers(t, d, old)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	ctx, pool := clientScope(t, d, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, in, out any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		once.Do(func() {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		})
		return invoke(ctx, method, in, out, cc, opts...)
	}))
	// 已借用但尚未发送时同址换代。旧调用必须携带原身份，避免被新实例执行。
	target := pool.Client().Target(old.ID)
	done := make(chan error, 1)
	go func() { done <- checkPeer(ctx, target) }()
	waitClientEvent(t, ctx, entered)
	old.stop()
	next := listenPeer(t, "next", old.Endpoint, nil)
	publishPeers(t, d, next)
	close(release)
	if err := <-done; status.Code(err) != codes.Unavailable || next.calls.Load() != 0 || next.rejected.Load() != 1 {
		t.Fatal("旧代调用误投", err)
	}
	if err := checkPeer(ctx, target); !errors.Is(err, ErrTargetUnavailable) {
		t.Fatal("旧视图仍能取得连接", err)
	}
	if err := checkPeer(ctx, pool.Client().Target(next.ID)); err != nil || next.calls.Load() != 1 {
		t.Fatal("新实例无法独立调用", err)
	}
}

func TestClientCloseDuringConstruction(t *testing.T) {
	d := discovery.NewServiceDirectory()
	peer := listenPeer(t, "game", "127.0.0.1:0", nil)
	publishPeers(t, d, peer)
	ctx, pool := clientScope(t, d)
	entered, release := make(chan struct{}), make(chan struct{})
	open := pool.open
	var late *grpc.ClientConn
	pool.open = func(endpoint string) (*grpc.ClientConn, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		conn, err := open(endpoint)
		late = conn
		return conn, err
	}
	done := make(chan error, 1)
	go func() { done <- checkPeer(ctx, pool.Client().Target(peer.ID)) }()
	waitClientEvent(t, ctx, entered)
	expired, cancel := context.WithCancel(ctx)
	cancel()
	if err := pool.Close(expired); !errors.Is(err, context.Canceled) {
		t.Fatal("构造期间关闭未保留未完成的连接", err)
	}
	close(release)
	if err := <-done; !errors.Is(err, ErrClientClosed) || peer.calls.Load() != 0 {
		t.Fatal("迟到的构造误发请求", err)
	}
	if err := pool.Close(ctx); err != nil || late == nil || late.GetState() != connectivity.Shutdown {
		t.Fatal("关闭未回收迟到连接", err)
	}
	if err := pool.Close(expired); err != nil {
		t.Fatal("已完成的关闭结果被后续等待者覆盖", err)
	}
}

func TestClientCallerIsolationAndCancellation(t *testing.T) {
	d := discovery.NewServiceDirectory()
	entered, canceled := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var addrs []string
	peer := listenPeer(t, "game", "127.0.0.1:0", func(ctx context.Context) error {
		p, _ := grpcpeer.FromContext(ctx)
		mu.Lock()
		addrs = append(addrs, p.Addr.String())
		first := len(addrs) == 1
		mu.Unlock()
		if first {
			close(entered)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		}
		return nil
	})
	publishPeers(t, d, peer)
	ctx, a := clientScope(t, d)
	_, b := clientScope(t, d)
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- checkPeer(call, a.Client().Target(peer.ID)) }()
	waitClientEvent(t, ctx, entered)
	if err := checkPeer(ctx, b.Client().Target(peer.ID)); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(ctx); err != nil {
		t.Fatal("实例 B 等待了 A 的在途调用", err)
	}
	cancel()
	if err := <-done; status.Code(err) != codes.Canceled || IsNotSent(err) {
		t.Fatal("服务端已接纳，取消不能判为未发送", err)
	}
	waitClientEvent(t, ctx, canceled)
	if err := checkPeer(ctx, a.Client().Target(peer.ID)); err != nil || peer.calls.Load() != 3 {
		t.Fatal("取消后重投或误伤后续调用", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(addrs) != 3 || addrs[0] == addrs[1] || addrs[0] != addrs[2] {
		t.Fatal("两个实例共用连接或取消导致不必要的重建", addrs)
	}
}
