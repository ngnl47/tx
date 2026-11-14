package rpc

import (
	"bytes"
	"context"
	"errors"
	"time"

	txlog "github.com/ngnl47/tx/log"
	txmetrics "github.com/ngnl47/tx/metrics"
	rpcpb "github.com/ngnl47/tx/modules/rpc/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	streamQueueItems = 1024
	streamQueueBytes = (8 << 20)
	streamBatchItems = 16
	streamBatchBytes = 64 << 10
)

type streamSendState uint8

const (
	streamSendWaiting streamSendState = iota
	streamSendQueued
	streamSendActive
	streamSendDone
)

// 普通 Tell 入队后拥有载荷；需要结果的请求在 done 关闭前由调用方持有。
type streamSend struct {
	ctx     context.Context
	request *rpcpb.StreamCallRequest
	size    int
	done    chan struct{}

	// 队列链接与发送状态由 callStream.mu 保护；同步项通过 done 发布结果。
	prev, next *streamSend
	state      streamSendState
	err        error
	sampled    bool
	started    time.Time
}

// tryTell 在目标流的有界队列中接纳一条消息。成功后由写协程负责，不再绑定调用方 ctx。
func (stream *callStream) tryTell(ctx context.Context, delivery *rpcpb.Delivery) error {
	item := &streamSend{ctx: context.Background(), request: &rpcpb.StreamCallRequest{Delivery: delivery, OneWay: true}}
	if stream.sendSamples.Add(1)&63 == 0 {
		item.sampled = true
		item.started = time.Now()
	}
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if stream.closed || stream.draining || stream.ctx.Err() != nil {
		return status.Error(codes.Unavailable, "rpc stream closed")
	}
	item.request.Id = stream.nextID + 1
	item.size = streamFrameItemSize(item.request)
	if stream.waitHead != nil || stream.outstanding >= stream.maxItems || item.size > stream.maxBytes-stream.outstandingBytes {
		return stream.waitTellLocked(ctx, item)
	}
	stream.nextID++
	delivery.Payload = bytes.Clone(delivery.Payload)
	stream.tells++
	stream.enqueue(item)
	return nil
}

func streamFrameItemSize(request *rpcpb.StreamCallRequest) int {
	size := proto.Size(request)
	return size + 1 + protowire.SizeVarint(uint64(size))
}

// drain 关闭普通准入，只给本节点已接纳的 Tell 留出有限的写出时间。
func (stream *callStream) drain(ctx context.Context) error {
	stream.mu.Lock()
	stream.draining = true
	pending := stream.tells > 0
	err := stream.tellErr
	stream.mu.Unlock()
	if pending {
		select {
		case <-stream.writerDone:
			return stream.tellErr
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	stream.fail(ErrSenderClosed)
	return err
}

// send 等待额度、登记请求并等待实际 Send。排队取消仅摘除本项；进入批次后
// 取消整条共享流且等实际 Send 退出，不能把入队或取消信号解释成发送完成。
func (stream *callStream) send(ctx context.Context, request *rpcpb.StreamCallRequest) error {
	item := &streamSend{ctx: ctx, request: request, size: streamFrameItemSize(request), done: make(chan struct{})}
	stream.mu.Lock()
	if err := ctx.Err(); err != nil {
		stream.mu.Unlock()
		return err
	}
	if stream.closed || stream.draining || stream.ctx.Err() != nil {
		stream.mu.Unlock()
		return status.Error(codes.Unavailable, "rpc stream closed")
	}
	// 等待项借用调用者请求；按 FIFO 获得容量后直接入发送队列，不唤醒调用者抢额度。
	item.prev = stream.waitTail
	if stream.waitTail == nil {
		stream.waitHead = item
	} else {
		stream.waitTail.next = item
	}
	stream.waitTail = item
	stream.admitWaiting()
	stream.mu.Unlock()
	select {
	case <-item.done:
	case <-ctx.Done():
		stream.mu.Lock()
		switch item.state {
		case streamSendWaiting, streamSendQueued:
			stream.unlink(item)
			stream.finish(item, ctx.Err())
			stream.admitWaiting()
		case streamSendActive:
			// 状态判断和取消在同一把锁中，迟到取消不能误伤下一批。
			stream.cancel()
		}
		stream.mu.Unlock()
		<-item.done
	}
	return item.err
}

// writeLoop 独占 gRPC Send，不扫描 Session、不等凑批。
// 等待新工作 → 取队首及已就绪的相邻 Tell → 一次 Send → 逐项完成并归还额度。
// Call 和取消控制各占一帧；单条大消息保持原传输限制，不切片、不重投。
func (stream *callStream) writeLoop() {
	defer close(stream.writerDone)
	for {
		stream.mu.Lock()
		if stream.closed || stream.ctx.Err() != nil || (stream.draining && stream.tells == 0) {
			stream.mu.Unlock()
			stream.fail(status.Error(codes.Unavailable, "rpc stream closed"))
			return
		}
		var items [streamBatchItems]*streamSend
		count, bytes := 0, 0
		for stream.head != nil && count < streamBatchItems {
			item := stream.head
			if count > 0 && (!items[0].request.OneWay || !item.request.OneWay || bytes+item.size > streamBatchBytes) {
				break
			}
			stream.unlink(item)
			if err := item.ctx.Err(); err != nil {
				stream.finish(item, err)
				continue
			}
			item.state = streamSendActive
			items[count] = item
			count++
			bytes += item.size
		}
		stream.admitWaiting()
		stream.mu.Unlock()
		if count == 0 {
			select {
			case <-stream.wake:
			case <-stream.ctx.Done():
			}
			continue
		}
		frame := &rpcpb.StreamCallFrame{Items: make([]*rpcpb.StreamCallRequest, count)}
		var sampled bool
		for i, item := range items[:count] {
			frame.Items[i] = item.request
			sampled = sampled || item.sampled
		}
		var sending, sent time.Time
		if sampled {
			sending = time.Now()
		}
		err := stream.client.Send(frame)
		if sampled {
			sent = time.Now()
		}
		stream.mu.Lock()
		// 同步 Call 在活跃发送中取消，需要先终止流再发布结果；普通 Tell 已脱离调用方 ctx。
		for _, item := range items[:count] {
			item.err = item.ctx.Err()
			if item.err != nil {
				stream.cancel()
			}
		}
		if err == nil && stream.ctx.Err() != nil {
			err = status.Error(codes.Unavailable, "rpc stream closed")
		}
		for _, item := range items[:count] {
			if item.sampled {
				txmetrics.RecordRPCStreamSend(sending.Sub(item.started), sent.Sub(sending))
			}
			itemErr := item.err
			if itemErr == nil {
				itemErr = err
			}
			stream.finish(item, itemErr)
		}
		if err == nil {
			stream.admitWaiting()
		}
		stream.mu.Unlock()
		if err != nil {
			if items[0].request.OneWay {
				txlog.Warn("rpc tell stream send failed", "unknown", count, "err", err)
			}
			stream.fail(err)
			return
		}
	}
}

// admitWaiting 在 mu 内按 FIFO 移交条数与字节额度；队首暂时放不下时不让后项插队。
// 等待者仅在发送完成或取消/关闭时醒来，不因正常容量归还发生广播唤醒。
func (stream *callStream) admitWaiting() {
	if stream.closed || stream.draining || stream.ctx.Err() != nil {
		return
	}
	for stream.waitHead != nil {
		item := stream.waitHead
		if err := item.ctx.Err(); err != nil {
			stream.unlink(item)
			stream.finish(item, err)
			continue
		}
		if stream.outstanding >= stream.maxItems || (stream.outstanding > 0 && stream.outstandingBytes+item.size > stream.maxBytes) {
			break
		}
		stream.unlink(item)
		if item.request.OneWay {
			stream.admitTellLocked(item)
		}
		stream.enqueue(item)
	}
}

// enqueue 由持锁调用者维护就绪队列和在途额度。
func (stream *callStream) enqueue(item *streamSend) {
	empty := stream.head == nil
	item.state = streamSendQueued
	item.prev = stream.tail
	if stream.tail == nil {
		stream.head = item
	} else {
		stream.tail.next = item
	}
	stream.tail = item
	stream.outstanding++
	stream.outstandingBytes += item.size
	if empty {
		select {
		case stream.wake <- struct{}{}:
		default:
		}
	}
}

// unlink 与 finish 的调用者持有 mu；等待容量不占额度，发送中的项目继续占用额度。
func (stream *callStream) unlink(item *streamSend) {
	head, tail := &stream.head, &stream.tail
	if item.state == streamSendWaiting {
		head, tail = &stream.waitHead, &stream.waitTail
	}
	if item.prev == nil {
		*head = item.next
	} else {
		item.prev.next = item.next
	}
	if item.next == nil {
		*tail = item.prev
	} else {
		item.next.prev = item.prev
	}
	item.prev, item.next = nil, nil
}
func (stream *callStream) finish(item *streamSend, err error) {
	if item.state != streamSendWaiting {
		stream.outstanding--
		stream.outstandingBytes -= item.size
	}
	item.state = streamSendDone
	item.err = err
	if item.done != nil {
		close(item.done)
	} else {
		stream.tells--
		if err != nil && stream.tellErr == nil {
			stream.tellErr = err
		}
	}
}

// waitTellLocked 等待本地额度，沿用已有 FIFO。成功时写者接管数据，调用者不等待 Send。
func (stream *callStream) waitTellLocked(ctx context.Context, item *streamSend) error {
	if item.size > stream.maxBytes {
		txmetrics.RecordTellQueueFull()
		return ErrTellQueueFull
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	item.ctx = wait
	stream.nextID++
	ready := make(chan struct{})
	item.done = ready
	item.prev = stream.waitTail
	if item.prev == nil {
		stream.waitHead = item
	} else {
		item.prev.next = item
	}
	stream.waitTail = item
	stream.mu.Unlock()
	select {
	case <-ready:
	case <-wait.Done():
	}
	stream.mu.Lock()
	if item.state == streamSendWaiting {
		stream.unlink(item)
		stream.finish(item, wait.Err())
		stream.admitWaiting()
	}
	if item.done == nil {
		return nil
	}
	if errors.Is(item.err, context.DeadlineExceeded) {
		txmetrics.RecordTellQueueFull()
		return errors.Join(ErrTellQueueFull, item.err)
	}
	return item.err
}
func (stream *callStream) admitTellLocked(item *streamSend) {
	item.request.Delivery.Payload = bytes.Clone(item.request.Delivery.Payload)
	item.ctx = context.Background()
	stream.tells++
	close(item.done)
	item.done = nil
}
