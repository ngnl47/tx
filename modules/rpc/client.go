package rpc

import (
	"context"
	"errors"
	"sync"

	"github.com/ngnl47/tx/internal/transport/grpctarget"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var (
	// ErrClientClosed 表示调用方实例已停止借出连接。
	ErrClientClosed = status.Error(codes.Unavailable, "rpc: client closed")
	// ErrTargetUnavailable 表示当前目录无法提供该实例的业务端点。
	// 不能将任意 Unavailable 都当作本地拒绝并自动重投。
	ErrTargetUnavailable = status.Error(codes.Unavailable, "rpc: target instance unavailable")
)

// Client 只借出定向 Unary 调用能力。Target 可以复用，每次 Invoke 才按实例 ID
// 解析端点。操作期限由调用方建立，发送后超时或断开不证明业务未执行。
type Client interface {
	Target(instanceID string) grpc.ClientConnInterface
}

type clientView struct{ pool *ClientPool }

func (v clientView) Target(instanceID string) grpc.ClientConnInterface {
	return target{pool: v.pool, id: instanceID}
}

type target struct {
	pool *ClientPool
	id   string
}

type borrowError struct{ error }

func (e *borrowError) Unwrap() error { return e.error }

// IsNotSent 只认本地在调用 gRPC 之前返回的借用失败。远端可能返回完全相同的状态码和文本。
// 仅用于判断当前这一次 Invoke，不能据此推断此前的定位、绑定或其他操作没有生效。
func IsNotSent(err error) bool {
	_, ok := err.(*borrowError)
	return ok
}

func (t target) Invoke(ctx context.Context, method string, in, out any, opts ...grpc.CallOption) error {
	g, err := t.pool.borrow(ctx, t.id)
	if err != nil {
		return &borrowError{err}
	}
	defer g.calls.Done()
	return g.conn.Invoke(grpctarget.WithInstance(ctx, t.id), method, in, out, opts...)
}

func (target) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "rpc: only unary calls are supported")
}

type generation struct {
	endpoint string
	ready    chan struct{}
	conn     *grpc.ClientConn
	err      error
	calls    sync.WaitGroup
}

// 仅在本代从可借用集合中移除后等待。
func (g *generation) wait() {
	<-g.ready
	g.calls.Wait()
}

// ClientPool 由发起调用的服务实例独占。每个目标实例只保留一代可借用连接，
// 地址变化或注销时，旧代仍为已经借用的调用服务。
type ClientPool struct {
	directory *discovery.ServiceDirectory
	open      func(string) (*grpc.ClientConn, error)

	mu       sync.Mutex
	live     map[string]*generation // 运行期可借用
	retained map[string]*generation // 排水时接管原表，留给物理关闭
	stop     chan struct{}
	drained  chan struct{}
	done     chan struct{}
	retiring sync.WaitGroup // 目录观察与已摘除的旧代工作
	closing  sync.WaitGroup // 包括已摘除旧代的物理释放
	closeErr error
}

// NewClient 借用已初始化的服务目录。宿主应在出站工作完成后关闭池，再释放目录。
func NewClient(d *discovery.ServiceDirectory, opts ...grpc.DialOption) *ClientPool {
	options := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry()}, opts...)
	p := &ClientPool{
		directory: d, live: make(map[string]*generation),
		stop: make(chan struct{}), drained: make(chan struct{}), done: make(chan struct{}),
		open: func(addr string) (*grpc.ClientConn, error) {
			return grpc.NewClient("passthrough:///"+addr, options...)
		},
	}
	p.retiring.Go(p.watch)
	return p
}

// Client 返回可并发使用的调用视图，借用方没有关闭权。
func (p *ClientPool) Client() Client { return clientView{p} }

// borrow 在池锁内登记本代借用，与退役互斥。构造和等待均不占用其他目标。
//
//	查目录 → 复用已就绪连接，或合并同目标的首次构造
//	      → 构造完成后复核实例和端点 → 登记调用
func (p *ClientPool) borrow(ctx context.Context, id string) (*generation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	if p.live == nil {
		p.mu.Unlock()
		return nil, ErrClientClosed
	}
	dst, ok := p.directory.LookupRouteInstance(id)
	if !ok || dst.Endpoint == "" {
		p.mu.Unlock()
		return nil, ErrTargetUnavailable
	}
	g := p.live[id]
	if g != nil && g.endpoint != dst.Endpoint {
		p.retire(id, g)
		g = nil
	}
	if g == nil {
		g = &generation{endpoint: dst.Endpoint, ready: make(chan struct{})}
		p.live[id] = g
		p.mu.Unlock()
		conn, err := p.open(g.endpoint)
		p.mu.Lock()
		g.conn, g.err = conn, err
		if err != nil && p.live[id] == g {
			delete(p.live, id)
		}
		close(g.ready)
	} else if g.conn == nil {
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-g.ready:
		}
		p.mu.Lock()
	} else {
		g.calls.Add(1)
		p.mu.Unlock()
		return g, nil
	}
	defer p.mu.Unlock()
	if p.live == nil {
		return nil, ErrClientClosed
	}
	if g.err != nil {
		return nil, g.err
	}
	if now, ok := p.directory.LookupRouteInstance(id); !ok || p.live[id] != g || now.Endpoint != g.endpoint {
		return nil, ErrTargetUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.calls.Add(1)
	return g, nil
}

func (p *ClientPool) watch() {
	for {
		changed := p.directory.Changes()
		p.mu.Lock()
		for id, g := range p.live {
			if p.directory.IsRetired(id, g.endpoint) {
				p.retire(id, g)
			}
		}
		p.mu.Unlock()
		select {
		case <-p.stop:
			return
		case <-changed:
		}
	}
}

// 持锁摘除后不再允许新增借用。单个旧代的等待及物理关闭不阻塞目录更新。
func (p *ClientPool) retire(id string, g *generation) {
	delete(p.live, id)
	p.retiring.Add(1)
	p.closing.Go(func() {
		txlog.Debug("rpc connection retiring", "targetInstanceID", id, "endpoint", g.endpoint)
		g.wait()
		p.retiring.Done()
		p.closeConn(id, g)
	})
}

func (p *ClientPool) closeConn(id string, g *generation) {
	if g.conn == nil {
		return
	}
	err := g.conn.Close()
	txlog.Debug("rpc connection closed", "targetInstanceID", id, "endpoint", g.endpoint, "err", err)
	if err != nil {
		p.mu.Lock()
		p.closeErr = errors.Join(p.closeErr, err)
		p.mu.Unlock()
	}
}

// beginDrain 持锁封闭新增借用和退役登记。已摘除的旧代独立释放，
// 存量连接整批移交，排水后无需逐连接挂起协程等待 Close。
func (p *ClientPool) beginDrain() {
	if p.live == nil {
		return
	}
	close(p.stop)
	active := p.live
	p.retained, p.live = active, nil
	go func() {
		for _, g := range active {
			g.wait()
		}
		p.retiring.Wait()
		close(p.drained)
	}()
}

// Drain 在出站使用者完成收尾后封闭借用，等待所有代的构造与调用退出。
// 存量连接留给 Close 释放。ctx 只限制本次等待，可并发续等。
func (p *ClientPool) Drain(ctx context.Context) error {
	p.mu.Lock()
	p.beginDrain()
	p.mu.Unlock()
	return waitClient(ctx, p.drained)
}

// Close 同时发起尚未开始的排水，并在排水结束后释放物理连接。
// ctx 不取消收尾。并发调用和超时后的续等共享同一结果。
func (p *ClientPool) Close(ctx context.Context) error {
	p.mu.Lock()
	p.beginDrain()
	if active := p.retained; active != nil {
		p.retained = nil
		go func() {
			<-p.drained
			for id, g := range active {
				p.closing.Go(func() { p.closeConn(id, g) })
			}
			p.closing.Wait()
			close(p.done)
		}()
	}
	p.mu.Unlock()
	if err := waitClient(ctx, p.done); err != nil {
		return err
	}
	return p.closeErr
}

func waitClient(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
