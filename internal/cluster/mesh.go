// Package cluster 将集群登记与具体传输接线，不处理业务授权和实体归属。
package cluster

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ngnl47/tx/internal/cluster/registry"
	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/mesh"
	"google.golang.org/grpc"
)

// Mesh 按 NID 复用定向客户端。首次使用才订阅，关闭后由宿主继续回收 Registry。
type Mesh struct {
	registry  *registry.Registry
	dial      []grpc.DialOption
	ctx       context.Context
	cancel    context.CancelFunc
	init      sync.Once
	err       error
	watcher   *registry.Watcher
	wg        sync.WaitGroup
	mu        sync.Mutex
	endpoints map[string]string
	clients   map[string]*mesh.Client
	closeOnce sync.Once
	closeErr  error
}

func NewMesh(r *registry.Registry, opts ...grpc.DialOption) *Mesh {
	ctx, cancel := context.WithCancel(context.Background())
	return &Mesh{ctx: ctx, cancel: cancel, registry: r, dial: opts, clients: make(map[string]*mesh.Client)}
}

func (m *Mesh) start() {
	if m.registry == nil {
		return
	}
	ctx, cancel := context.WithTimeout(m.ctx, 10*time.Second)
	defer cancel()
	w, err := m.registry.Watch(ctx, "mesh")
	if err != nil {
		m.err = err
		return
	}
	m.watcher = w
	// Registry 的首份 Next 就是同一修订的完整快照，无需先做一次 Services。
	members, err := w.Next()
	if err != nil {
		m.err = err
		return
	}
	m.update(members)
	m.wg.Go(func() {
		for {
			members, err := w.Next()
			if err != nil {
				return
			}
			m.update(members)
		}
	})
}

func (m *Mesh) update(members []*registry.ServiceInstance) {
	endpoints := make(map[string]string, len(members))
	for _, member := range members {
		ep, err := url.Parse(member.Endpoint)
		if err == nil && ep.Scheme == "grpc" && ep.Host != "" {
			endpoints[member.ID] = ep.Host
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, c := range m.clients {
		if endpoints[id] != m.endpoints[id] {
			c.Resolve(endpoints[id])
		}
	}
	m.endpoints = endpoints
}

// Client 接受现行 direct://实例ID 和 direct://主机:端口。调用者只借用，不负责关闭。
func (m *Mesh) Client(target string) (*mesh.Client, error) {
	id, ok := strings.CutPrefix(target, "direct://")
	if !ok || id == "" || strings.ContainsAny(id, "/?#") {
		return nil, transport.ErrInvalidArgument
	}
	m.init.Do(m.start)
	if m.err != nil {
		return nil, m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ctx.Err() != nil {
		return nil, net.ErrClosed
	}
	if c := m.clients[id]; c != nil {
		return c, nil
	}
	addr := m.endpoints[id]
	if _, _, err := net.SplitHostPort(id); err == nil {
		addr = id
	}
	c, err := mesh.NewClient(id, addr, m.dial...)
	if err != nil {
		return nil, err
	}
	m.clients[id] = c
	return c, nil
}

func (m *Mesh) Close() error {
	m.closeOnce.Do(func() {
		m.cancel()
		m.init.Do(func() {})
		if m.watcher != nil {
			_ = m.watcher.Stop()
		}
		m.wg.Wait()
		m.mu.Lock()
		clients := m.clients
		m.clients = nil
		m.endpoints = nil
		m.mu.Unlock()
		for _, c := range clients {
			m.closeErr = errors.Join(m.closeErr, c.Close())
		}
	})
	return m.closeErr
}
