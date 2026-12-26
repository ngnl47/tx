package oneway

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/ngnl47/tx/internal/transport"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// Scheme 标识服务发现记录中的单向通信端点。
const Scheme = "oneway"

// Server 属于一个接收实例。每条连接独立按读取顺序交接，不另设接收队列。
type Server struct {
	// OnFailure 由宿主在 Start 前设置，仅统计已握手连接上的协议解帧失败。
	OnFailure func(string)

	id       string
	receiver Receiver
	codec    *packet.Codec
	receive  func(string, Direction, Frame)
	listener net.Listener
	endpoint string
	ctx      context.Context
	start    sync.Once
	stop     func() error
	done     chan struct{}
	err      error
}

// Prepare 取得实际监听端口，公布后由宿主调用 Start，回滚则直接 Close。
// receive 一经调用即接管非空 Body，包括拒绝路径。连接关闭不撤销已接纳的工作。
func Prepare(address, id string, receiver Receiver, codec *packet.Codec, receive func(source string, dir Direction, f Frame)) (*Server, error) {
	if !validID(id) || (receiver != NodeReceiver && receiver != GateReceiver) || codec == nil || receive == nil {
		return nil, transport.ErrInvalidArgument
	}
	ln, endpoint, err := transport.ListenEndpoint(Scheme, address, false)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		id: id, receiver: receiver, codec: codec, receive: receive,
		listener: ln, endpoint: endpoint, ctx: ctx, done: make(chan struct{}),
		stop: sync.OnceValue(func() error {
			cancel()
			return ln.Close()
		}),
	}, nil
}

// Endpoint 返回服务发现使用的单向通信端点。
func (s *Server) Endpoint() string { return s.endpoint }

// Addr 返回实际绑定的监听地址，可与公布地址不同。
func (s *Server) Addr() string { return s.listener.Addr().String() }

// Start 仅开放一次接收，关闭后不可重启。
func (s *Server) Start() {
	s.start.Do(func() { go s.serve() })
}

// Close 中断监听、握手和读取，等待已进入的接收回调返回。
func (s *Server) Close() error {
	err := s.stop()
	s.start.Do(func() { close(s.done) })
	<-s.done
	return errors.Join(s.err, err)
}

func (s *Server) serve() {
	var readers sync.WaitGroup
	var delay time.Duration
	for s.ctx.Err() == nil {
		c, err := s.listener.Accept()
		if err == nil {
			delay = 0
			readers.Go(func() { s.read(c) })
			continue
		}
		if s.ctx.Err() != nil {
			break
		}
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Temporary() {
			s.err = err
			break
		}
		// 暂时无法接收连接时退避，避免耗尽文件描述符后空转。
		delay = min(time.Second, max(5*time.Millisecond, delay*2))
		select {
		case <-time.After(delay):
		case <-s.ctx.Done():
		}
	}
	s.stop()
	readers.Wait()
	close(s.done)
}

func (s *Server) read(c net.Conn) {
	closeConn := sync.OnceFunc(func() { _ = c.Close() })
	stop := context.AfterFunc(s.ctx, closeConn)
	defer closeConn()
	defer stop()

	source, dir, err := ServerHandshake(s.ctx, c, s.receiver, s.id)
	if err != nil {
		return
	}
	r := bufio.NewReaderSize(c, 64<<10)
	for {
		f, err := ReadFrame(r, dir, s.codec)
		if err != nil {
			switch err {
			case transport.ErrInvalidMessage, transport.ErrMessageTooLarge, io.ErrUnexpectedEOF:
				if s.OnFailure != nil && s.ctx.Err() == nil {
					s.OnFailure("unpack")
				}
			}
			return
		}
		// 关闭套接字后读缓冲中仍可能留有完整的后续帧。
		if s.ctx.Err() != nil {
			if f.Body != nil {
				f.Body.Release()
			}
			return
		}
		s.receive(source, dir, f)
	}
}
