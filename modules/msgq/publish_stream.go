package msgq

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	txlog "github.com/ngnl47/tx/log"
	txmetrics "github.com/ngnl47/tx/metrics"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type grpcPublishItem struct {
	request  *msgqpb.PublishRequest
	queuedAt time.Time
}

type grpcPublishStream struct {
	ctx    context.Context
	cancel context.CancelFunc
	batch  grpc.BidiStreamingClient[msgqpb.PublishFrame, msgqpb.PublishRoleRejection]
	reject func(RoleBinding)
	items  chan grpcPublishItem

	// mu 串行化本地准入与关闭队列；不在锁内等待可用空间或网络。
	mu         sync.Mutex
	closed     bool
	done       chan struct{}
	closeErr   error
	writerDone chan struct{}
	writerErr  error // 由写协程在关闭 writerDone 前发布。

	admission publishAdmission
	samples   atomic.Uint64
}

const (
	publishQueueCapacity = 256
	publishBatchItems    = 16
	publishBatchBytes    = 64 << 10
)

type publishLane struct {
	stream  *grpcPublishStream
	opening *publishStreamOpening
}

type publishStreamOpening struct {
	done   chan struct{}
	cancel context.CancelFunc
	stream *grpcPublishStream
	err    error
}

func newGRPCPublishStream(ctx context.Context, cancel context.CancelFunc, client msgqpb.MailboxServiceClient, reject func(RoleBinding), capacity int) (*grpcPublishStream, error) {
	if capacity == 0 {
		capacity = publishQueueCapacity
	}
	publisher := &grpcPublishStream{
		ctx: ctx, cancel: cancel, reject: reject,
		items: make(chan grpcPublishItem, capacity), done: make(chan struct{}), writerDone: make(chan struct{}),
	}
	var err error
	publisher.batch, err = client.PublishBatchStream(ctx)
	if err != nil {
		cancel()
		return nil, mailboxClientError(err)
	}
	go publisher.writeLoop()
	go publisher.readLoop(publisher.batch.Recv)
	return publisher, nil
}

func (publisher *grpcPublishStream) send(ctx context.Context, request *msgqpb.PublishRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// 本进程构造的发布消息只复制协议字段，不复制 protobuf 的内部状态。
	queued := &msgqpb.PublishRequest{
		Kind:       request.Kind,
		SessionId:  request.SessionId,
		RoleId:     request.RoleId,
		InstanceId: request.InstanceId,
		Generation: request.Generation,
		Payload:    bytes.Clone(request.Payload),
	}
	item := grpcPublishItem{request: queued}
	if publisher.samples.Add(1)&63 == 0 {
		item.queuedAt = time.Now()
	}
	publisher.mu.Lock()
	if publisher.closed {
		publisher.mu.Unlock()
		return ErrSenderClosed
	}
	if err := ctx.Err(); err != nil {
		publisher.mu.Unlock()
		return err
	}
	if !publisher.admission.pending.Load() {
		select {
		case publisher.items <- item:
			publisher.mu.Unlock()
			return nil
		default:
		}
	}
	return publisher.fullLocked(ctx, item)
}

// writeLoop 先取首条，批量流只追加此刻已经排队的项。超过字节预算的一项留作下批首条。
func (publisher *grpcPublishStream) writeLoop() {
	var next grpcPublishItem
	defer func() {
		unsent := 0
		if next.request != nil {
			unsent++
		}
		for range publisher.items {
			unsent++
		}
		if unsent > 0 && publisher.writerErr == nil {
			publisher.writerErr = publisher.closeErr
			if publisher.writerErr == nil {
				publisher.writerErr = io.ErrUnexpectedEOF
			}
		}
		if unsent > 0 || publisher.closeErr != nil {
			txlog.Warn("closed downlink publish stream", "unsent", unsent, "err", publisher.closeErr)
		}
		close(publisher.writerDone)
	}()
	for {
		first := next
		next = grpcPublishItem{}
		if first.request == nil {
			select {
			case <-publisher.ctx.Done():
				publisher.finish(publisher.ctx.Err())
				return
			case item, ok := <-publisher.items:
				if !ok {
					publisher.writerErr = mailboxClientError(publisher.batch.CloseSend())
					publisher.finish(publisher.writerErr)
					return
				}
				publisher.spaceAvailable()
				first = item
			}
		}
		if err := publisher.ctx.Err(); err != nil {
			next = first
			publisher.finish(err)
			return
		}
		var size int
		var err error
		size, next, err = publisher.writeBatch(first)
		if err != nil {
			err = mailboxClientError(err)
			publisher.writerErr = err
			txmetrics.RecordPublishStreamError()
			txlog.Error("async downlink publish stream send failed", "err", err, "unknown", size)
			publisher.finish(err)
			return
		}
	}
}

// writeBatch 只由本流写协程执行。遇到暂时为空、条数或编码字节上限即发出。
func (publisher *grpcPublishStream) writeBatch(first grpcPublishItem) (int, grpcPublishItem, error) {
	items := []*msgqpb.PublishRequest{first.request}
	var sampled [publishBatchItems]time.Time
	nSample := 0
	if !first.queuedAt.IsZero() {
		sampled[0] = first.queuedAt
		nSample++
	}
	size := publishItemBytes(first.request)
	var next grpcPublishItem
collect:
	for len(items) < publishBatchItems && size < publishBatchBytes {
		select {
		case item, ok := <-publisher.items:
			if !ok {
				break collect
			}
			publisher.spaceAvailable()
			n := publishItemBytes(item.request)
			if size+n > publishBatchBytes {
				next = item
				break collect
			}
			items = append(items, item.request)
			size += n
			if !item.queuedAt.IsZero() {
				sampled[nSample] = item.queuedAt
				nSample++
			}
		default:
			break collect
		}
	}
	var start time.Time
	if nSample > 0 {
		start = time.Now()
	}
	err := publisher.batch.Send(&msgqpb.PublishFrame{Items: items})
	if nSample > 0 {
		duration := time.Since(start)
		for _, queued := range sampled[:nSample] {
			txmetrics.RecordPublishStream(start.Sub(queued), duration)
		}
	}
	return len(items), next, err
}

func publishItemBytes(request *msgqpb.PublishRequest) int {
	return 1 + protowire.SizeBytes(proto.Size(request))
}

func (publisher *grpcPublishStream) readLoop(recv func() (*msgqpb.PublishRoleRejection, error)) {
	for {
		rejection, err := recv()
		if errors.Is(err, io.EOF) {
			publisher.finish(nil)
			return
		}
		if err != nil {
			publisher.finish(mailboxClientError(err))
			return
		}
		binding := RoleBinding{
			RoleID: rejection.GetRoleId(), InstanceID: rejection.GetInstanceId(), Generation: rejection.GetGeneration(),
		}
		if binding.Validate() != nil {
			publisher.finish(ErrInvalidMailboxResponse)
			return
		}
		if publisher.reject != nil {
			publisher.reject(binding)
		}
	}
}

func (publisher *grpcPublishStream) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return publisher.closeContext(ctx)
}

func (publisher *grpcPublishStream) closeContext(ctx context.Context) error {
	publisher.mu.Lock()
	// 已结束的历史断流不计入本次主动排水。
	alreadyClosed := publisher.closed
	publisher.seal()
	publisher.mu.Unlock()
	select {
	case <-publisher.writerDone:
		if alreadyClosed {
			return nil
		}
		return publisher.writerErr
	case <-ctx.Done():
		publisher.finish(ctx.Err())
		return ctx.Err()
	}
}

// seal 在持有 mu 时关闭本地准入。写协程继续按 FIFO 处理已有项。
func (publisher *grpcPublishStream) seal() {
	if !publisher.closed {
		publisher.closed = true
		a := &publisher.admission
		for e := a.waiters.Front(); e != nil; e = a.waiters.Front() {
			a.complete(e, ErrSenderClosed)
		}
		close(publisher.items)
	}
}

func (publisher *grpcPublishStream) finish(err error) {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	select {
	case <-publisher.done:
		return
	default:
	}
	publisher.seal()
	publisher.closeErr = err
	publisher.cancel()
	close(publisher.done)
}

func (c *grpcConnection) publish(ctx context.Context) (*grpcPublishStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.streamMu.Lock()
	if c.closed {
		c.streamMu.Unlock()
		return nil, ErrSenderClosed
	}
	lane := &c.publisher
	if lane.stream != nil {
		select {
		case <-lane.stream.done:
			lane.stream = nil
		default:
			stream := lane.stream
			c.streamMu.Unlock()
			return stream, nil
		}
	}
	if c.closedCh == nil {
		c.closedCh = make(chan struct{})
	}
	closed := c.closedCh
	opening := lane.opening
	if opening == nil {
		streamCtx, cancel := context.WithCancel(context.Background())
		opening = &publishStreamOpening{done: make(chan struct{}), cancel: cancel}
		lane.opening = opening
		go c.openPublisher(streamCtx, lane, opening, c.publishCapacity)
	}
	c.streamMu.Unlock()
	select {
	case <-opening.done:
		return opening.stream, opening.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-closed:
		return nil, ErrSenderClosed
	}
}

func (c *grpcConnection) openPublisher(ctx context.Context, lane *publishLane, opening *publishStreamOpening, capacity int) {
	stream, err := newGRPCPublishStream(ctx, opening.cancel, c.client, c.rejectRole, capacity)
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	lane.opening = nil
	if c.closed {
		err = ErrSenderClosed
		if stream != nil {
			stream.finish(err)
			stream = nil
		}
	}
	if err == nil {
		lane.stream = stream
	}
	opening.stream, opening.err = stream, err
	close(opening.done)
}

func (c *grpcConnection) SendSession(ctx context.Context, sessionID, _ int64, payload []byte) error {
	stream, err := c.publish(ctx)
	if err != nil {
		return err
	}
	return stream.send(ctx, &msgqpb.PublishRequest{Kind: msgqpb.PublishRequest_KIND_SESSION, SessionId: sessionID, Payload: payload})
}

func (c *grpcConnection) SendRole(ctx context.Context, binding RoleBinding, payload []byte) error {
	stream, err := c.publish(ctx)
	if err != nil {
		return err
	}
	return stream.send(ctx, &msgqpb.PublishRequest{
		Kind: msgqpb.PublishRequest_KIND_ROLE, RoleId: binding.RoleID,
		InstanceId: binding.InstanceID, Generation: binding.Generation, Payload: payload,
	})
}
