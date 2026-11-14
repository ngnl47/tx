package rpc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/instanceconn"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/discovery"
	rpcpb "github.com/ngnl47/tx/modules/rpc/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

var (
	ErrDialerNil               = errors.New("rpc: dialer is nil")
	ErrTransportCredentialsNil = errors.New("rpc: transport credentials are nil")
	ErrTellQueueFull           = errors.New("rpc: tell queue full")
	ErrSenderClosed            = errors.New("rpc: sender is closed")
	ErrDeliveryRejected        = errors.New("rpc: delivery rejected")
	ErrStreamCallUnsupported   = errors.New("rpc: stream call is unsupported by connection")
	ErrStreamTellUnsupported   = errors.New("rpc: stream tell is unsupported by connection")
)

// Connection 通过已经解析的 endpoint 发送消息；TellAccepted 等待接收端回执，Call 等待结果。
type Connection interface {
	TellAccepted(context.Context, Delivery) error
	Call(context.Context, Delivery) (Result, error)
	Close() error
}

// StreamCallConnection 在目标连接上复用一条双向流完成独立调用。
// 内置 gRPC 实现的分阶段取消与同流影响见 Sender.CallStream；
// 自定义连接实现应明确自己的取消边界，不把取消解释为业务未执行。
type StreamCallConnection interface {
	CallStream(context.Context, Delivery) (Result, error)
}

// StreamTellConnection 将普通消息交给本地有界队列，不等待写流或远端回执。
// 内置 gRPC 实现的接纳、取消与容量边界见 Sender.TellStream。
type StreamTellConnection interface {
	TellStream(context.Context, Delivery) error
}

// Dialer 建立到指定服务实例的连接。
type Dialer interface {
	Dial(context.Context, discovery.Instance) (Connection, error)
}

// GRPCDialer 使用显式配置的凭据建立 gRPC 连接。
type GRPCDialer struct {
	connections int
	credentials credentials.TransportCredentials
	options     []grpc.DialOption
}

// NewGRPCDialer 创建 gRPC dialer。调用方必须显式选择 TLS 或不安全凭据。
func NewGRPCDialer(transportCredentials credentials.TransportCredentials, options ...grpc.DialOption) (*GRPCDialer, error) {
	return NewGRPCDialerWithConnections(0, transportCredentials, options...)
}

// NewGRPCDialerWithConnections 配置每目标物理连接数，零值使用默认 5。
func NewGRPCDialerWithConnections(count int, transportCredentials credentials.TransportCredentials, options ...grpc.DialOption) (*GRPCDialer, error) {
	if transportCredentials == nil {
		return nil, ErrTransportCredentialsNil
	}
	count, err := instanceconn.Count(count)
	if err != nil {
		return nil, err
	}
	return &GRPCDialer{
		connections: count,
		credentials: transportCredentials,
		options:     append([]grpc.DialOption(nil), options...),
	}, nil
}

func (d *GRPCDialer) dial(instance discovery.Instance) (*grpcConnection, error) {
	if d == nil || d.credentials == nil {
		return nil, ErrTransportCredentialsNil
	}
	options := make([]grpc.DialOption, 0, len(d.options)+1)
	options = append(options, grpc.WithTransportCredentials(d.credentials))
	options = append(options, d.options...)
	connection, err := grpc.NewClient("passthrough:///"+instance.Endpoint, options...)
	if err != nil {
		return nil, err
	}
	return &grpcConnection{
		connection: connection,
		client:     rpcpb.NewDeliveryServiceClient(connection),
	}, nil
}

type grpcConnection struct {
	maxItems, maxBytes int
	connection         *grpc.ClientConn
	client             rpcpb.DeliveryServiceClient

	streamMu sync.Mutex
	stream   *callStream
	opening  *streamOpening
	closed   bool

	// 写循环可能先从 stream 摘除；连接关闭仍等待所有旧流的实际 Send 退出。
	writers sync.WaitGroup

	// 重复关闭共享同一轮本地排水和连接关闭结果。
	closeOnce sync.Once
	closeErr  error
}

// 开流在连接锁外进行；并发调用者只等待同一次开流，各自可以取消等待。
type streamOpening struct {
	done   chan struct{}
	cancel context.CancelFunc
	stream *callStream
	err    error
}

func (c *grpcConnection) TellAccepted(ctx context.Context, delivery Delivery) error {
	request, err := deliveryToProto(delivery)
	if err != nil {
		return err
	}
	ack, err := c.client.Deliver(ctx, request)
	if err != nil {
		return err
	}
	if ack == nil {
		return ErrDeliveryRejected
	}
	if ack.GetErrorCode() != "" {
		return fmt.Errorf("%w: %s", ErrDeliveryRejected, ack.GetErrorCode())
	}
	if !ack.GetAccepted() {
		return ErrDeliveryRejected
	}
	return nil
}

func (c *grpcConnection) Call(ctx context.Context, delivery Delivery) (Result, error) {
	request, err := deliveryToProto(delivery)
	if err != nil {
		return Result{}, err
	}
	response, err := c.client.Call(ctx, request)
	if err != nil {
		return Result{}, err
	}
	return resultFromProto(response)
}

func (c *grpcConnection) Close() error {
	c.closeOnce.Do(func() {
		c.streamMu.Lock()
		c.closed = true
		stream := c.stream
		c.stream = nil
		if opening := c.opening; opening != nil {
			opening.cancel()
			opening.err = ErrSenderClosed
			close(opening.done)
			c.opening = nil
		}
		c.streamMu.Unlock()
		if stream != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			c.closeErr = stream.drain(ctx)
			cancel()
		}
		c.closeErr = errors.Join(c.closeErr, c.connection.Close())
		c.writers.Wait()
	})
	return c.closeErr
}

type streamCallReply struct {
	result Result
	err    error
}

type callStream struct {
	maxItems, maxBytes int
	client             rpcpb.DeliveryService_CallStreamClient
	ctx                context.Context
	cancel             context.CancelFunc
	cancelQueue        chan uint64
	onClose            func(*callStream)

	// mu 保护发送队列、额度、逐项完成状态和响应关联表；I/O 始终在锁外。
	mu                            sync.Mutex
	head, tail                    *streamSend
	outstanding, outstandingBytes int
	tells                         int
	tellErr                       error // 本流已接纳 Tell 的首次本地写出失败。
	draining                      bool
	waitHead, waitTail            *streamSend
	wake                          chan struct{}
	writerDone                    chan struct{}
	pending                       map[uint64]chan streamCallReply
	nextID                        uint64
	closed                        bool

	sendSamples atomic.Uint64
}

func (c *grpcConnection) CallStream(ctx context.Context, delivery Delivery) (Result, error) {
	return c.streamRequest(ctx, delivery)
}

func (c *grpcConnection) TellStream(ctx context.Context, delivery Delivery) error {
	request, err := deliveryToProto(delivery)
	if err != nil {
		return err
	}
	stream, err := c.getCallStream(ctx)
	if err != nil {
		return err
	}
	return stream.tryTell(ctx, request)
}

func (c *grpcConnection) streamRequest(ctx context.Context, delivery Delivery) (Result, error) {
	request, err := deliveryToProto(delivery)
	if err != nil {
		return Result{}, err
	}
	stream, err := c.getCallStream(ctx)
	if err != nil {
		return Result{}, err
	}
	reply := make(chan streamCallReply, 1)
	stream.mu.Lock()
	if stream.closed {
		stream.mu.Unlock()
		return Result{}, status.Error(codes.Unavailable, "rpc stream closed")
	}
	stream.nextID++
	id := stream.nextID
	stream.pending[id] = reply
	stream.mu.Unlock()
	defer func() {
		stream.mu.Lock()
		delete(stream.pending, id)
		stream.mu.Unlock()
	}()
	err = stream.send(ctx, &rpcpb.StreamCallRequest{Id: id, Delivery: request})
	if err != nil {
		return Result{}, err
	}
	select {
	case outcome := <-reply:
		return outcome.result, outcome.err
	case <-ctx.Done():
		select {
		case stream.cancelQueue <- id:
		default:
			stream.fail(status.Error(codes.ResourceExhausted, "stream cancellation queue full"))
		}
		return Result{}, ctx.Err()
	}
}

func (c *grpcConnection) getCallStream(ctx context.Context) (*callStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.streamMu.Lock()
	if c.closed {
		c.streamMu.Unlock()
		return nil, ErrSenderClosed
	}
	if stream := c.stream; stream != nil {
		stream.mu.Lock()
		closed := stream.closed || stream.ctx.Err() != nil
		stream.mu.Unlock()
		if !closed {
			c.streamMu.Unlock()
			return stream, nil
		}
	}
	// 取消已生效时不等待接收循环回调摘除；旧 onClose 按指针比较，不影响新流。
	c.stream = nil
	opening := c.opening
	if opening == nil {
		streamCtx, cancel := context.WithCancel(context.Background())
		opening = &streamOpening{done: make(chan struct{}), cancel: cancel}
		c.opening = opening
		go c.openCallStream(streamCtx, opening)
	}
	c.streamMu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-opening.done:
		return opening.stream, opening.err
	}
}

// openCallStream 由连接发起。Close 可先唤醒等待者，迟到的建流结果不能重新绑定到连接。
func (c *grpcConnection) openCallStream(streamCtx context.Context, opening *streamOpening) {
	client, err := c.client.CallStream(streamCtx)
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	if c.closed {
		return
	}
	c.opening = nil
	defer close(opening.done)
	if err != nil {
		opening.cancel()
		opening.err = err
		return
	}

	maxItems, maxBytes := c.maxItems, c.maxBytes
	if maxItems == 0 {
		maxItems, maxBytes = streamQueueItems, streamQueueBytes
	}
	stream := &callStream{
		maxItems: maxItems, maxBytes: maxBytes,
		client:      client,
		ctx:         streamCtx,
		cancel:      opening.cancel,
		cancelQueue: make(chan uint64, 1024),
		wake:        make(chan struct{}, 1),
		writerDone:  make(chan struct{}),
		pending:     make(map[uint64]chan streamCallReply),
	}
	stream.onClose = func(current *callStream) {
		c.streamMu.Lock()
		if c.stream == current {
			c.stream = nil
		}
		c.streamMu.Unlock()
	}
	c.stream = stream
	opening.stream = stream
	go stream.receive()
	go stream.sendCancels()
	c.writers.Add(1)
	go func() { defer c.writers.Done(); stream.writeLoop() }()
}

func (stream *callStream) sendCancels() {
	for {
		select {
		case id := <-stream.cancelQueue:
			err := stream.send(stream.ctx, &rpcpb.StreamCallRequest{Id: id, Cancel: true})
			if err != nil {
				stream.fail(err)
				return
			}
		case <-stream.ctx.Done():
			return
		}
	}
}

func (stream *callStream) receive() {
	for {
		response, err := stream.client.Recv()
		if err != nil {
			stream.fail(err)
			return
		}
		stream.mu.Lock()
		reply := stream.pending[response.GetId()]
		delete(stream.pending, response.GetId())
		stream.mu.Unlock()
		if reply == nil {
			continue // 调用方已超时；远端是否执行过保持未知。
		}
		if response.GetErrorCode() != 0 {
			reply <- streamCallReply{err: status.Error(codes.Code(response.GetErrorCode()), response.GetErrorMessage())}
			continue
		}
		result, err := resultFromProto(response.GetResult())
		reply <- streamCallReply{result: result, err: err}
	}
}

func (stream *callStream) fail(err error) {
	stream.mu.Lock()
	if stream.closed {
		stream.mu.Unlock()
		return
	}
	stream.closed = true
	for stream.waitHead != nil {
		item := stream.waitHead
		stream.unlink(item)
		stream.finish(item, err)
	}
	pending := stream.pending
	stream.pending = nil
	discarded := 0
	for stream.head != nil {
		item := stream.head
		if item.request.OneWay {
			discarded++
		}
		stream.unlink(item)
		stream.finish(item, err)
	}
	stream.mu.Unlock()
	if discarded > 0 {
		txlog.Warn("closed rpc tell stream", "unsent", discarded, "err", err)
	}
	stream.cancel()
	stream.onClose(stream)
	for _, reply := range pending {
		reply <- streamCallReply{err: err}
	}
}

// Sender 解析路由，并为每个实例身份复用连接。
type Sender struct {
	directory   discovery.Directory
	dialer      Dialer
	connections *instanceconn.Cache[Connection]
}

// NewSender 创建支持路由的消息发送器。
func NewSender(directory discovery.Directory, dialer Dialer) (*Sender, error) {
	if directory == nil {
		return nil, ErrDirectoryNil
	}
	if dialer == nil {
		return nil, ErrDialerNil
	}
	return &Sender{
		directory:   directory,
		dialer:      dialer,
		connections: instanceconn.New[Connection](directory),
	}, nil
}

// TellAccepted 等待目标实例 Receiver 返回接收回执，不承诺持久化或后续业务完成。
func (s *Sender) TellAccepted(ctx context.Context, delivery Delivery) error {
	if s == nil {
		return ErrSenderClosed
	}
	if err := delivery.Validate(); err != nil {
		return err
	}
	instance, err := Resolve(s.directory, delivery.Route)
	if err != nil {
		return err
	}
	connection, err := s.connection(ctx, instance)
	if err != nil {
		return err
	}
	return connection.TellAccepted(ctx, delivery)
}

// Call 解析消息路由并将消息发送到选中的 endpoint，等待远端返回同步结果。
func (s *Sender) Call(ctx context.Context, delivery Delivery) (Result, error) {
	if s == nil {
		return Result{}, ErrSenderClosed
	}
	if err := delivery.Validate(); err != nil {
		return Result{}, err
	}
	instance, err := Resolve(s.directory, delivery.Route)
	if err != nil {
		return Result{}, err
	}
	connection, err := s.connection(ctx, instance)
	if err != nil {
		return Result{}, err
	}
	return connection.Call(ctx, delivery)
}

// CallStream 在目标实例的长流上发送单项调用，等待该项业务结果，不自动重投。
// 内置 gRPC 实现中：等待开流、额度或队列时取消只结束本次等待；请求已进入发送批次的
// gRPC Send 时，取消可关闭共享流并等待 Send 返回，同批及同流其他未完成调用可能失败。
// 已发送、仅等待结果时通过请求编号提交取消控制；控制队列满或传输失败仍可使流失效。
// 取消或超时不证明远端业务已停止或未执行。
func (s *Sender) CallStream(ctx context.Context, delivery Delivery) (Result, error) {
	if s == nil {
		return Result{}, ErrSenderClosed
	}
	if err := delivery.Validate(); err != nil {
		return Result{}, err
	}
	instance, err := Resolve(s.directory, delivery.Route)
	if err != nil {
		return Result{}, err
	}
	connection, err := s.connection(ctx, instance)
	if err != nil {
		return Result{}, err
	}
	stream, ok := connection.(StreamCallConnection)
	if !ok {
		return Result{}, ErrStreamCallUnsupported
	}
	return stream.CallStream(ctx, delivery)
}

// TellStream 向目标实例的有界队列提交普通消息。nil 表示本地接纳，
// 队满按 FIFO 等待本地额度，最多 5 秒，期限到达返回 ErrTellQueueFull 和期限错误；接纳后输入缓冲区可立即复用，取消不再撤回消息。
// 写入失败由发送器处理，不自动重投。首次寻址和等待建流受调用方期限约束，取消等待只影响本次请求。
func (s *Sender) TellStream(ctx context.Context, delivery Delivery) error {
	if s == nil {
		return ErrSenderClosed
	}
	if err := delivery.Validate(); err != nil {
		return err
	}
	instance, err := Resolve(s.directory, delivery.Route)
	if err != nil {
		return err
	}
	connection, err := s.connection(ctx, instance)
	if err != nil {
		return err
	}
	stream, ok := connection.(StreamTellConnection)
	if !ok {
		return ErrStreamTellUnsupported
	}
	return stream.TellStream(ctx, delivery)
}

// Close 排空当前流已接纳的 Tell，关闭实例连接并返回本地排水和连接关闭错误。
func (s *Sender) Close() error {
	if s == nil {
		return nil
	}
	return s.connections.Close()
}

func (s *Sender) connection(ctx context.Context, instance discovery.Instance) (Connection, error) {
	connection, err := s.connections.Get(ctx, instance, s.dialer.Dial)
	if errors.Is(err, instanceconn.ErrClosed) {
		return nil, ErrSenderClosed
	}
	if errors.Is(err, instanceconn.ErrStaleInstance) {
		return nil, ErrRouteUnavailable
	}
	return connection, err
}

func deliveryToProto(delivery Delivery) (*rpcpb.Delivery, error) {
	if err := delivery.Validate(); err != nil {
		return nil, err
	}
	route, err := routeToProto(delivery.Route)
	if err != nil {
		return nil, err
	}
	return &rpcpb.Delivery{
		Route:       route,
		MessageType: delivery.MessageType,
		CommandHash: delivery.CommandHash,
		Payload:     delivery.Payload,
	}, nil
}

func routeToProto(route Route) (*rpcpb.Route, error) {
	if err := route.Validate(); err != nil {
		return nil, err
	}
	converted := &rpcpb.Route{
		Service:    route.Service,
		InstanceId: route.InstanceID,
	}
	switch route.Kind {
	case RouteService:
		converted.Kind = rpcpb.RouteKind_ROUTE_KIND_SERVICE
	case RouteInstance:
		converted.Kind = rpcpb.RouteKind_ROUTE_KIND_INSTANCE
	default:
		return nil, ErrInvalidRoute
	}
	return converted, nil
}
