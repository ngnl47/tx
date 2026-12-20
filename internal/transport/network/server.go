package network

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtaci/kcp-go/v5"
)

type Protocol string

const (
	WS  Protocol = "ws"
	KCP Protocol = "kcp"
	TCP Protocol = "tcp"
)

// Server 在 Start 成功后公布实际监听地址。停止后可以重新启动，各轮独立收尾。
type Server struct {
	Options
	Protocol       Protocol
	Address        string
	CheckOrigin    func(*http.Request) bool
	MaxConnections int
	mu             sync.Mutex
	active         *listener
	next           atomic.Int64
}

type listener struct {
	net.Listener
	udp      net.PacketConn
	http     *http.Server
	owner    *Server
	mu       sync.Mutex
	stopping bool
	upgrades sync.WaitGroup
	conns    map[*Conn]struct{}
	done     chan struct{}
	err      error
}

func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		return s.Address
	}
	return s.active.Addr().String()
}

func listenNetwork(proto, addr string) string {
	host, _, _ := net.SplitHostPort(addr)
	if ip, err := netip.ParseAddr(host); err == nil && ip.Is4() {
		return proto + "4"
	}
	return proto
}

func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return errors.New("network: server already started")
	}
	if s.Codec == nil {
		return errors.New("network: missing packet codec")
	}
	l := &listener{owner: s, conns: make(map[*Conn]struct{}), done: make(chan struct{})}
	var err error
	switch s.Protocol {
	case KCP:
		// 分开持有监听与 UDP 套接字。先停接纳，再让现有会话结束写入。
		l.udp, err = net.ListenPacket(listenNetwork("udp", s.Address), s.Address)
		if err != nil {
			return err
		}
		l.Listener, err = kcp.ServeConn(nil, 0, 0, l.udp)
		if err != nil {
			_ = l.udp.Close()
			return err
		}
	case TCP, WS:
		l.Listener, err = net.Listen(listenNetwork("tcp", s.Address), s.Address)
		if err != nil {
			return err
		}
		if s.Protocol == WS {
			mux := http.NewServeMux()
			mux.HandleFunc("/{$}", l.upgrade)
			l.http = &http.Server{Handler: mux}
		}
	default:
		return errors.New("network: unsupported protocol")
	}
	s.active = l
	go l.serve()
	return nil
}

func (s *Server) Stop() error {
	s.mu.Lock()
	l := s.active
	s.mu.Unlock()
	if l == nil {
		return net.ErrClosed
	}
	l.stop()
	<-l.done
	return l.err
}

func (l *listener) stop() {
	l.mu.Lock()
	if l.stopping {
		l.mu.Unlock()
		return
	}
	l.stopping = true
	l.mu.Unlock()
	_ = l.Listener.Close()
}

func (l *listener) serve() {
	if l.http != nil {
		l.err = l.http.Serve(l.Listener)
	} else {
		l.err = l.accept()
	}
	if errors.Is(l.err, net.ErrClosed) || errors.Is(l.err, http.ErrServerClosed) || errors.Is(l.err, io.ErrClosedPipe) {
		l.err = nil
	}
	l.stop()
	if l.http != nil {
		// Serve 已退出，先关掉尚未升级的 HTTP 连接，再等已劫持的连接完成登记或拒绝。
		_ = l.http.Close()
	}
	l.upgrades.Wait()
	l.mu.Lock()
	conns := make([]*Conn, 0, len(l.conns))
	for c := range l.conns {
		conns = append(conns, c)
	}
	l.mu.Unlock()
	for _, c := range conns {
		c.Shutdown(false)
	}
	for _, c := range conns {
		<-c.Done()
	}
	if l.udp != nil {
		l.err = errors.Join(l.err, l.udp.Close())
	}
	l.owner.mu.Lock()
	l.owner.active = nil
	close(l.done)
	l.owner.mu.Unlock()
}

func (l *listener) accept() error {
	var backoff time.Duration
	for {
		raw, err := l.Accept()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Temporary() {
				backoff = min(time.Second, max(5*time.Millisecond, backoff*2))
				time.Sleep(backoff)
				continue
			}
			return err
		}
		backoff = 0
		l.attach(stream(raw))
	}
}

func (l *listener) upgrade(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	if l.stopping {
		l.mu.Unlock()
		http.Error(w, "server closed", http.StatusServiceUnavailable)
		return
	}
	l.upgrades.Add(1)
	l.mu.Unlock()
	defer l.upgrades.Done()
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "upgrade required", http.StatusUpgradeRequired)
		return
	}
	u := websocket.Upgrader{CheckOrigin: l.owner.CheckOrigin, ReadBufferSize: 4096, WriteBufferSize: 4096}
	if raw, err := u.Upgrade(w, r, nil); err == nil {
		l.attach(wsSocket{raw})
	}
}

func (l *listener) attach(raw socket) {
	l.mu.Lock()
	limit := l.owner.MaxConnections
	if limit == 0 {
		limit = 5000
	}
	if l.stopping || len(l.conns) >= limit {
		l.mu.Unlock()
		_ = raw.Close()
		return
	}
	c := newConn(l.owner.next.Add(1), raw, &l.owner.Options, true)
	l.conns[c] = struct{}{}
	l.mu.Unlock()
	go func() {
		c.run()
		l.mu.Lock()
		delete(l.conns, c)
		l.mu.Unlock()
	}()
}

// Client 可复用拨号配置。KCP 的 UDP 拨号只创建本地会话，对端身份由后续握手确认。
type Client struct {
	Options
	Protocol    Protocol
	DialTimeout time.Duration
	next        atomic.Int64
}

func (c *Client) Dial(ctx context.Context, addr string) (*Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.Codec == nil {
		return nil, errors.New("network: missing packet codec")
	}
	var s socket
	switch c.Protocol {
	case WS:
		d := websocket.Dialer{HandshakeTimeout: c.DialTimeout, ReadBufferSize: 4096}
		conn, _, err := d.DialContext(ctx, addr, nil)
		if err != nil {
			return nil, err
		}
		s = wsSocket{conn}
	case KCP:
		conn, err := kcp.DialWithOptions(addr, nil, 0, 0)
		if err != nil {
			return nil, err
		}
		s = stream(conn)
	case TCP:
		d := net.Dialer{Timeout: c.DialTimeout}
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		s = stream(conn)
	default:
		return nil, errors.New("network: unsupported protocol")
	}
	conn := newConn(c.next.Add(1), s, &c.Options, false)
	go conn.run()
	return conn, nil
}
