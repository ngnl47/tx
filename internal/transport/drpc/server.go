package drpc

import (
	"context"
	"errors"
	"net"
	"runtime/debug"
	"sync"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/log"
)

// 同一来源的不同逻辑连接各有独立的回执恢复窗口。
type peer struct {
	kind  Kind
	id    string
	epoch uint64
}

type retained struct {
	outbox
	until time.Time
	timer *time.Timer
}

// Server 只在正式监听成功后交付地址。每个监听器只装配一类命令。
type Server struct {
	ln       net.Listener
	endpoint string
	opts     QueueOptions
	node     NodeProvider
	gate     GateProvider
	ctx      context.Context
	cancel   context.CancelFunc
	start    sync.Once
	done     chan struct{}
	err      error
	mu       sync.Mutex
	replies  map[peer]*retained
}

// PrepareNode 由宿主保留监听端口。公布成功才接收请求，启动失败直接 Close。
func PrepareNode(address string, opts QueueOptions, p NodeProvider) (*Server, error) {
	return prepare(address, opts, p, nil)
}

func ListenNode(address string, opts QueueOptions, p NodeProvider) (*Server, error) {
	return listen(address, opts, p, nil)
}

func ListenGate(address string, opts QueueOptions, p GateProvider) (*Server, error) {
	return listen(address, opts, nil, p)
}

func listen(address string, opts QueueOptions, node NodeProvider, gate GateProvider) (*Server, error) {
	s, err := prepare(address, opts, node, gate)
	if err == nil {
		s.Start()
	}
	return s, err
}

func prepare(address string, opts QueueOptions, node NodeProvider, gate GateProvider) (*Server, error) {
	if node == nil && gate == nil {
		return nil, transport.ErrInvalidArgument
	}
	ln, ep, err := transport.ListenEndpoint("drpc", address, false)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{ln: ln, endpoint: ep, opts: opts, ctx: ctx, cancel: cancel, done: make(chan struct{}), node: node, gate: gate, replies: make(map[peer]*retained)}
	return s, nil
}

// Start 只启动一次接收循环。已回滚的监听不会重新开放。
func (s *Server) Start() {
	s.start.Do(func() { go s.serve() })
}

func (s *Server) Endpoint() string { return s.endpoint }
func (s *Server) Addr() string     { return s.ln.Addr().String() }
func (s *Server) Wait() error      { <-s.done; return s.err }

// Close 中断网络等待，等待已分派的控制操作及读写结束，不把未送达的回执当作确认。
func (s *Server) Close() error {
	s.cancel()
	_ = s.ln.Close()
	s.start.Do(func() { close(s.done) })
	return s.Wait()
}

func (s *Server) serve() {
	var wg sync.WaitGroup
	var delay time.Duration
	for s.ctx.Err() == nil {
		conn, err := s.ln.Accept()
		if err != nil {
			if s.ctx.Err() != nil {
				break
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Temporary() {
				delay = min(time.Second, max(5*time.Millisecond, delay*2))
				select {
				case <-time.After(delay):
				case <-s.ctx.Done():
				}
				continue
			}
			s.err = err
			break
		}
		delay = 0
		wg.Go(func() { s.handle(conn) })
	}
	s.cancel()
	_ = s.ln.Close()
	wg.Wait()
	s.mu.Lock()
	for k := range s.replies {
		s.drop(k)
	}
	s.mu.Unlock()
	close(s.done)
}

// 每条物理连接的业务身份只在握手成功后生效。
//
//	握手 → 接续同代回执 → 顺序读帧 → 投递同步交接，控制异步响应
//	断开 → 中断读写 → 等待控制任务 → 清理或暂存未写回执
func (s *Server) handle(conn net.Conn) {
	q := newOutbox(s.opts)
	var from peer
	var work sync.WaitGroup
	q.exchange(s.ctx, conn, false, func(ctx context.Context) {
		r := reader(conn)
		var deadline time.Time
		for ctx.Err() == nil {
			now := time.Now()
			if now.Add(2 * heartbeatInterval).After(deadline) {
				// 沿用两次心跳间隔加巡检粒度。持续有业务帧时无需额外心跳。
				deadline = now.Add(3 * heartbeatInterval)
				_ = conn.SetReadDeadline(deadline)
			}
			f, err := Read(r)
			if err != nil {
				return
			}
			if f.Heartbeat {
				continue
			}
			if from.id == "" {
				if f.Command != Handshake {
					f.Body.Release()
					continue
				}
				kind, id, epoch, err := DecodeHandshake(f.Body.Bytes())
				f.Body.Release()
				if err != nil {
					return
				}
				from = peer{kind, id, epoch}
				// 握手在恢复队列和业务分派之前同步写完，不进入待恢复回执。
				ack := EncodeStatus(Handshake, f.Seq, OK)
				_, err = conn.Write(ack.Bytes())
				ack.Release()
				if err != nil {
					return
				}
				s.resume(ctx, from, q)
				continue
			}
			if f.Command == Handshake || f.Seq == 0 && f.Body.Len() == 0 {
				f.Body.Release()
				continue
			}
			// 上下行与连接事件按读取顺序同步交接。控制操作可并发完成，靠 Seq 关联。
			switch f.Command {
			case Deliver, Trigger, Push, Multicast, Broadcast, Publish:
				s.handleFrame(ctx, from, f, q)
			default:
				work.Go(func() {
					defer func() {
						if v := recover(); v != nil {
							log.Error("DRPC 控制命令异常", "command", f.Command, "panic", v, "stack", string(debug.Stack()))
						}
					}()
					s.handleFrame(ctx, from, f, q)
				})
			}
		}
	})
	work.Wait()
	if len(q.queue) > 0 {
		s.retain(from, q)
	}
}

func (s *Server) handleFrame(ctx context.Context, from peer, f Frame, q outbox) {
	if reply := s.dispatch(from, f); reply != nil {
		_ = q.submit(ctx, ctx, reply)
	}
}

// 仅保留未被写者取出的回执。已写批次不重发，握手本身也不恢复。
func (s *Server) retain(k peer, q outbox) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil || k.id == "" {
		q.discard()
		return
	}
	s.drop(k)
	const ttl = time.Second
	item := &retained{outbox: q, until: time.Now().Add(ttl)}
	s.replies[k] = item
	item.timer = time.AfterFunc(ttl, func() {
		s.mu.Lock()
		if s.replies[k] == item {
			s.drop(k)
		}
		s.mu.Unlock()
	})
}

func (s *Server) drop(k peer) {
	if old := s.replies[k]; old != nil {
		delete(s.replies, k)
		old.timer.Stop()
		old.discard()
	}
}

func (s *Server) resume(ctx context.Context, k peer, q outbox) {
	s.mu.Lock()
	old := s.replies[k]
	if old != nil {
		delete(s.replies, k)
		old.timer.Stop()
	}
	s.mu.Unlock()
	if old == nil {
		return
	}
	if time.Now().After(old.until) {
		old.discard()
		return
	}
	for len(old.queue) > 0 {
		b := <-old.queue
		if q.submit(ctx, ctx, b) != nil {
			old.discard()
			return
		}
	}
}
