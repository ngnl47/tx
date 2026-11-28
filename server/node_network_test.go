package server_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/dobyte/due/network/tcp/v2"
	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/gate"
	"github.com/dobyte/due/v2/core/endpoint"
	dueerr "github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/locate"
	"github.com/dobyte/due/v2/network"
	"github.com/dobyte/due/v2/packet"
	"github.com/dobyte/due/v2/registry"
	"github.com/dobyte/due/v2/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 夹具只替代外部注册中心；due 自己的 Watch、路由和 DRPC 均实际运行。
type rpcNodeRegistry struct {
	mu      sync.Mutex
	values  map[string]registry.ServiceInstance
	changed chan struct{}
}

func newRPCNodeRegistry() *rpcNodeRegistry {
	return &rpcNodeRegistry{values: map[string]registry.ServiceInstance{}, changed: make(chan struct{})}
}
func (*rpcNodeRegistry) Name() string { return "test-registry" }
func (r *rpcNodeRegistry) Register(_ context.Context, value *registry.ServiceInstance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.values[value.Name+"/"+value.ID] = *value
	close(r.changed)
	r.changed = make(chan struct{})
	return nil
}
func (r *rpcNodeRegistry) Deregister(_ context.Context, value *registry.ServiceInstance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.values, value.Name+"/"+value.ID)
	close(r.changed)
	r.changed = make(chan struct{})
	return nil
}
func (r *rpcNodeRegistry) Services(_ context.Context, name string) ([]*registry.ServiceInstance, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshot(name), nil
}
func (r *rpcNodeRegistry) snapshot(name string) (out []*registry.ServiceInstance) {
	for _, v := range r.values {
		if v.Name == name {
			out = append(out, &v)
		}
	}
	return
}
func (r *rpcNodeRegistry) Watch(_ context.Context, name string) (registry.Watcher, error) {
	ctx, cancel := context.WithCancel(context.Background())
	return &rpcNodeWatcher{registry: r, name: name, ctx: ctx, cancel: cancel}, nil
}
func (*rpcNodeRegistry) Close() error { return nil }

type rpcNodeWatcher struct {
	registry *rpcNodeRegistry
	name     string
	ctx      context.Context
	cancel   context.CancelFunc
	next     <-chan struct{}
}

func (w *rpcNodeWatcher) Next() ([]*registry.ServiceInstance, error) {
	if w.next != nil {
		select {
		case <-w.next:
		case <-w.ctx.Done():
			return nil, dueerr.ErrWatcherStopped
		}
	}
	if w.ctx.Err() != nil {
		return nil, dueerr.ErrWatcherStopped
	}
	w.registry.mu.Lock()
	defer w.registry.mu.Unlock()
	w.next = w.registry.changed
	return w.registry.snapshot(w.name), nil
}
func (w *rpcNodeWatcher) Stop() error { w.cancel(); return nil }

// 复用 due Transporter 的服务登记契约，使用真实 loopback gRPC 并记录网络接收次数。
type nodeTestTransport struct {
	transport.Transporter
	members *rpcNodeRegistry
	calls   atomic.Int32
	mu      sync.Mutex
	clients map[string]*grpc.ClientConn
}

func (*nodeTestTransport) Name() string                           { return "test-grpc" }
func (*nodeTestTransport) SetDefaultDiscovery(registry.Discovery) {}
func (p *nodeTestTransport) NewServer() (transport.Server, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		p.calls.Add(1)
		return next(ctx, req)
	}))
	server := &nodeTestRPCServer{server: s, listener: listener}
	p.mu.Lock()
	p.mu.Unlock()
	return server, nil
}
func (p *nodeTestTransport) NewClient(target string) (transport.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	conn := p.clients[target]
	if conn == nil {
		instances, _ := p.members.Services(context.Background(), cluster.Mesh.String())
		var address string
		for _, ins := range instances {
			if ins.ID == strings.TrimPrefix(target, "direct://") {
				ep, err := endpoint.ParseEndpoint(ins.Endpoint)
				if err != nil {
					return nil, err
				}
				address = ep.Address()
			}
		}
		if address == "" {
			return nil, fmt.Errorf("目标没有登记: %s", target)
		}
		var err error
		conn, err = grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		p.clients[target] = conn
	}
	return nodeTestClient{conn}, nil
}
func (p *nodeTestTransport) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.clients {
		_ = c.Close()
	}
	return nil
}

type nodeTestClient struct{ conn *grpc.ClientConn }

func (c nodeTestClient) Client() any { return c.conn }
func (c nodeTestClient) Call(ctx context.Context, service, method string, in, out any, _ ...any) error {
	return c.conn.Invoke(ctx, "/"+service+"/"+method, in, out)
}

type nodeTestRPCServer struct {
	server   *grpc.Server
	listener net.Listener
	stop     sync.Once
}

func (s *nodeTestRPCServer) Start() error {
	err := s.server.Serve(s.listener)
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
func (s *nodeTestRPCServer) Stop() error    { s.stop.Do(s.server.GracefulStop); return nil }
func (s *nodeTestRPCServer) Addr() string   { return s.listener.Addr().String() }
func (s *nodeTestRPCServer) Scheme() string { return "grpc" }
func (s *nodeTestRPCServer) Endpoint() *endpoint.Endpoint {
	return endpoint.NewEndpoint("grpc", s.Addr(), false)
}
func (s *nodeTestRPCServer) RegisterService(desc, provider any) error {
	s.server.RegisterService(desc.(*grpc.ServiceDesc), provider)
	return nil
}

// 本测试不接入外网客户端，只替代监听器；Gate→Node 的发现、握手与投递均走真实 due。
// 第二次 Next 开始说明首份名单已被 Linker 消费；不重投业务消息等待就绪。
type snapshotRegistry struct {
	registry.Registry
	ready chan struct{}
}

func (r *snapshotRegistry) Watch(ctx context.Context, kind string) (registry.Watcher, error) {
	w, err := r.Registry.Watch(ctx, kind)
	if err != nil || kind != cluster.Node.String() {
		return w, err
	}
	return &snapshotWatcher{Watcher: w, ready: r.ready}, nil
}

type snapshotWatcher struct {
	registry.Watcher
	ready chan struct{}
	calls int
}

func (w *snapshotWatcher) Next() ([]*registry.ServiceInstance, error) {
	w.calls++
	if w.calls == 2 {
		close(w.ready)
	}
	return w.Watcher.Next()
}

// 连接身份在夹具中预置；消息仍由原生 Gate 按公布的 Route 和 Locator 分派。
type rpcGateListener struct {
	network.Server
	uid       int64
	connected chan error
}

func (s *rpcGateListener) OnConnect(next network.ConnectHandler) {
	s.Server.OnConnect(func(c network.Conn) { next(c); s.connected <- c.Bind(s.uid) })
}
func nativeGateClient(t *testing.T, ctx context.Context, id string, uid int64, members registry.Registry, bindings locate.Locator) net.Conn {
	t.Helper()
	ready := &snapshotRegistry{Registry: members, ready: make(chan struct{})}
	listener := &rpcGateListener{Server: tcp.NewServer(tcp.WithServerAddr("127.0.0.1:0"), tcp.WithServerHeartbeatInterval(0), tcp.WithServerAuthorizeTimeout(0)), uid: uid, connected: make(chan error, 1)}
	g := gate.NewGate(gate.WithID(id), gate.WithRegistry(ready), gate.WithLocator(bindings), gate.WithAddr("127.0.0.1:0"), gate.WithServer(listener), gate.WithLinkerConnNum(1))
	g.Init()
	g.Start()
	c, err := net.DialTimeout("tcp", listener.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); g.Close(); g.Destroy() })
	select {
	case err := <-listener.connected:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-ready.ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return c
}
func sendNativeFrame(t *testing.T, c net.Conn, route int32, body []byte) {
	t.Helper()
	b, err := packet.PackMessage(route, 0, body)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Write(b.Bytes())
	b.Release()
	if err != nil {
		t.Fatal(err)
	}
}
