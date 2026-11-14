package rpc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	rpcpb "github.com/ngnl47/tx/modules/rpc/pb"
)

// 等调用者进入等待分支后再推进传输，避免用 sleep 猜测容量竞争时序。
type observedWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func observeWait(ctx context.Context) *observedWaitContext {
	return &observedWaitContext{Context: ctx, waiting: make(chan struct{})}
}
func (ctx *observedWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}
func replyToCall(transport *heldFrameClient, request *rpcpb.StreamCallRequest) {
	transport.replies <- &rpcpb.StreamCallResponse{Id: request.Id, Result: &rpcpb.Result{MessageType: "ok"}}
}

func TestStreamCapacityFIFO(t *testing.T) {
	c, s, transport := newHeldFrame(t)
	if err := tell(t.Context(), c, "active", make([]byte, 7<<20)); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, transport.frames)
	firstCtx := observeWait(t.Context())
	first := startCall(firstCtx, c, "first", make([]byte, 2<<20))
	awaitValue(t, firstCtx.waiting)
	wait, stop := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer stop()
	if err := tell(wait, c, "small", nil); !errors.Is(err, ErrTellQueueFull) {
		t.Fatalf("小 Tell 绕过已等待容量的 Call：%v", err)
	}
	lastCtx := observeWait(t.Context())
	last := startCall(lastCtx, c, "last", nil)
	awaitValue(t, lastCtx.waiting)
	waitOutstanding(t, s, 1)
	transport.release <- nil
	for _, name := range []string{"first", "last"} {
		frame := awaitValue(t, transport.frames)
		if len(frame.Items) != 1 || frame.Items[0].Delivery.MessageType != name {
			t.Fatalf("容量放行顺序错误：%v", frame)
		}
		transport.release <- nil
		replyToCall(transport, frame.Items[0])
	}
	for _, done := range []<-chan error{first, last} {
		if err := awaitValue(t, done); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStreamCapacityHeadCancelAndFailure(t *testing.T) {
	for _, action := range []string{"cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			c, s, transport := newHeldFrame(t)
			if err := tell(t.Context(), c, "active", make([]byte, 7<<20)); err != nil {
				t.Fatal(err)
			}
			awaitValue(t, transport.frames)
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			firstCtx := observeWait(parent)
			first := startCall(firstCtx, c, "first", make([]byte, 2<<20))
			awaitValue(t, firstCtx.waiting)
			lastCtx := observeWait(t.Context())
			last := startCall(lastCtx, c, "last", nil)
			awaitValue(t, lastCtx.waiting)
			if action == "close" {
				s.fail(ErrSenderClosed)
				for _, done := range []<-chan error{first, last} {
					if err := awaitValue(t, done); !errors.Is(err, ErrSenderClosed) {
						t.Fatal(err)
					}
				}
				transport.release <- nil
			} else {
				cancel()
				if err := awaitValue(t, first); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				waitOutstanding(t, s, 2)
				transport.release <- nil
				frame := awaitValue(t, transport.frames)
				if len(frame.Items) != 1 || frame.Items[0].Delivery.MessageType != "last" {
					t.Fatalf("取消队首后未推进：%v", frame)
				}
				transport.release <- nil
				replyToCall(transport, frame.Items[0])
				if err := awaitValue(t, last); err != nil {
					t.Fatal(err)
				}
			}
			waitOutstanding(t, s, 0)
		})
	}
}

// 保持底层 Send 阻塞，测量突发提交的接纳与满额拒绝，按全部提交尝试计时。
func BenchmarkStreamCapacityBurst(b *testing.B) {
	for _, workers := range []int{100, 10000} {
		b.Run(fmt.Sprint(workers), func(b *testing.B) {
			const perWorker = 10
			var accepted atomic.Int64
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				client := &blockedStreamClient{entered: make(chan struct{})}
				c := &grpcConnection{client: client}
				ctx := b.Context()
				s, err := c.getCallStream(ctx)
				if err != nil {
					b.Fatal(err)
				}
				if err := tell(ctx, c, "blocked", nil); err != nil {
					b.Fatal(err)
				}
				awaitValue(b, client.entered)
				delivery := Delivery{Route: InstanceRoute("game"), MessageType: "bench", Payload: make([]byte, 128)}
				start := make(chan struct{})
				var workersDone sync.WaitGroup
				for range workers {
					workersDone.Go(func() {
						<-start
						var n int64
						for range perWorker {
							err := c.TellStream(ctx, delivery)
							if err == nil {
								n++
							} else if !errors.Is(err, ErrTellQueueFull) {
								b.Error(err)
								return
							}
						}
						accepted.Add(n)
					})
				}
				b.StartTimer()
				close(start)
				workersDone.Wait()
				b.StopTimer()
				client.stop()
				drainCtx, cancel := context.WithTimeout(b.Context(), 3*time.Second)
				s.drain(drainCtx)
				cancel()
				awaitValue(b, s.writerDone)
			}
			attempts := workers * perWorker * b.N
			b.ReportMetric(float64(attempts)/b.Elapsed().Seconds(), "attempts/s")
			b.ReportMetric(100*float64(accepted.Load())/float64(attempts), "accepted-%")
		})
	}
}

func TestStreamCapacityOversizedSingleton(t *testing.T) {
	c, _, transport := newHeldFrame(t)
	payload := make([]byte, 8<<20)
	if err := tell(t.Context(), c, "large", payload); !errors.Is(err, ErrTellQueueFull) {
		t.Fatalf("空队列接纳了编码后超过 8 MiB 的 Tell：%v", err)
	}
	call := startCall(t.Context(), c, "largeCall", payload)
	frame := awaitValue(t, transport.frames)
	if len(frame.Items) != 1 || frame.Items[0].GetDelivery().GetMessageType() != "largeCall" {
		t.Fatalf("超大 Call 未独占发送：%v", frame)
	}
	wait, stop := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer stop()
	if err := tell(wait, c, "small", nil); !errors.Is(err, ErrTellQueueFull) {
		t.Fatalf("超大 Call 在途时接纳了 Tell：%v", err)
	}
	transport.release <- nil
	replyToCall(transport, frame.Items[0])
	if err := awaitValue(t, call); err != nil {
		t.Fatal(err)
	}
}
