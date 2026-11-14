package rpc

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	rpcpb "github.com/ngnl47/tx/modules/rpc/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// 测试传输允许单独控制“已进入 Send”和“Send 真正退出”，检查取消不能提前返回。
type heldFrameClient struct {
	rpcpb.DeliveryServiceClient
	frames    chan *rpcpb.StreamCallFrame
	release   chan error
	replies   chan *rpcpb.StreamCallResponse
	canceled  chan struct{}
	afterSend func()
}
type heldFrameStream struct {
	grpc.ClientStream
	ctx   context.Context
	owner *heldFrameClient
}

func (c *heldFrameClient) CallStream(ctx context.Context, _ ...grpc.CallOption) (rpcpb.DeliveryService_CallStreamClient, error) {
	return &heldFrameStream{ctx: ctx, owner: c}, nil
}
func (s *heldFrameStream) Send(frame *rpcpb.StreamCallFrame) error {
	s.owner.frames <- frame
	select {
	case err := <-s.owner.release:
		if s.owner.afterSend != nil {
			s.owner.afterSend()
		}
		return err
	case <-s.ctx.Done():
	}
	close(s.owner.canceled)
	<-s.owner.release
	return s.ctx.Err()
}
func (s *heldFrameStream) Recv() (*rpcpb.StreamCallResponse, error) {
	select {
	case reply := <-s.owner.replies:
		return reply, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}
func newHeldFrame(t *testing.T) (*grpcConnection, *callStream, *heldFrameClient) {
	t.Helper()
	raw, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	client := &heldFrameClient{frames: make(chan *rpcpb.StreamCallFrame, 2048), release: make(chan error, 2048), replies: make(chan *rpcpb.StreamCallResponse, 2), canceled: make(chan struct{})}
	connection := &grpcConnection{connection: raw, client: client}
	stream, err := connection.getCallStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stream.fail(ErrSenderClosed); close(client.release); <-stream.writerDone; _ = raw.Close() })
	return connection, stream, client
}
func waitOutstanding(t *testing.T, s *callStream, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.mu.Lock()
		got := s.outstanding
		s.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("在途=%d，期望%d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}
func awaitValue[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("等待结果超时")
		var zero T
		return zero
	}
}

func tell(ctx context.Context, c *grpcConnection, name string, payload []byte) error {
	return c.TellStream(ctx, Delivery{Route: InstanceRoute("game"), MessageType: name, Payload: payload})
}

func startCall(ctx context.Context, c *grpcConnection, name string, payload []byte) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := c.CallStream(ctx, Delivery{Route: InstanceRoute("game"), MessageType: name, Payload: payload})
		result <- err
	}()
	return result
}

func TestTellStreamReturnsWhileSendIsBlocked(t *testing.T) {
	c, _, transport := newHeldFrame(t)
	done := make(chan error, 1)
	ctx := t.Context()
	go func() { done <- tell(ctx, c, "active", nil) }()
	awaitValue(t, transport.frames)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Tell 已取得本地额度，仍在等待底层 Send")
	}
}

func TestCallCancelWaitsForSendAndClose(t *testing.T) {
	c, s, transport := newHeldFrame(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sent := startCall(ctx, c, "active", nil)
	awaitValue(t, transport.frames)
	cancel()
	awaitValue(t, transport.canceled)
	// 接收循环已经摘除旧流，Close 仍需等待旧 Send 真正退出。
	deadline := time.Now().Add(time.Second)
	for {
		c.streamMu.Lock()
		detached := c.stream == nil
		c.streamMu.Unlock()
		if detached {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("旧流未摘除")
		}
		time.Sleep(time.Millisecond)
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-sent:
		t.Fatalf("实际 Send 尚未退出却返回：%v", err)
	case <-closed:
		t.Fatal("Close 未等待旧 Send 退出")
	case <-time.After(20 * time.Millisecond):
	}
	transport.release <- nil
	if err := <-sent; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	awaitValue(t, s.writerDone)
}

func TestTellCapacityIncludesActiveSend(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload int
		limit   int
	}{{"items", 0, 1024}, {"bytes", 1 << 20, 7}} {
		t.Run(test.name, func(t *testing.T) {
			c, s, transport := newHeldFrame(t)
			ctx := t.Context()
			payload := make([]byte, test.payload)
			if err := tell(ctx, c, "active", payload); err != nil {
				t.Fatal(err)
			}
			awaitValue(t, transport.frames)
			for i := 1; i < test.limit; i++ {
				if err := tell(ctx, c, "queued", payload); err != nil {
					t.Fatalf("第 %d 项：%v", i+1, err)
				}
			}
			wait, stop := context.WithTimeout(ctx, 10*time.Millisecond)
			defer stop()
			if err := tell(wait, c, "full", payload); !errors.Is(err, ErrTellQueueFull) {
				t.Fatalf("满额 Tell 返回 %v", err)
			}
			transport.release <- nil
			sent := 1
			for sent < test.limit {
				frame := awaitValue(t, transport.frames)
				for _, item := range frame.Items {
					if item.GetDelivery().GetMessageType() != "queued" {
						t.Fatalf("出现未接纳的项：%v", item)
					}
				}
				sent += len(frame.Items)
				transport.release <- nil
			}
			if sent != test.limit {
				t.Fatalf("已接纳 %d 项，实际发送 %d 项", test.limit, sent)
			}
			waitOutstanding(t, s, 0)
			if err := tell(ctx, c, "next", payload); err != nil {
				t.Fatalf("排空后无法接纳：%v", err)
			}
			frame := awaitValue(t, transport.frames)
			if len(frame.Items) != 1 || frame.Items[0].GetDelivery().GetMessageType() != "next" {
				t.Fatalf("排空后的帧：%v", frame)
			}
			transport.release <- nil
		})
	}
}

func TestBatchOrderAndCallBoundary(t *testing.T) {
	c, s, transport := newHeldFrame(t)
	if err := tell(t.Context(), c, "active", nil); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, transport.frames)
	for i := range 19 {
		if err := tell(t.Context(), c, fmt.Sprint(i), nil); err != nil {
			t.Fatal(err)
		}
	}
	callCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	called := startCall(callCtx, c, "call", nil)
	waitOutstanding(t, s, 21)
	if err := tell(t.Context(), c, "tail", nil); err != nil {
		t.Fatal(err)
	}
	transport.release <- nil
	index := 0
	for _, size := range []int{16, 3, 1, 1} {
		frame := awaitValue(t, transport.frames)
		if len(frame.Items) != size {
			t.Fatalf("批量=%d，期望%d", len(frame.Items), size)
		}
		for _, item := range frame.Items {
			expected := fmt.Sprint(index)
			if index == 19 {
				expected = "call"
			}
			if index == 20 {
				expected = "tail"
			}
			if item.Delivery.MessageType != expected {
				t.Fatalf("项%d=%s", index, item.Delivery.MessageType)
			}
			index++
		}
		transport.release <- nil
	}
	cancel()
	if err := <-called; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	control := awaitValue(t, transport.frames)
	if len(control.Items) != 1 || !control.Items[0].Cancel {
		t.Fatal("Call 取消控制未单独发送")
	}
	transport.release <- nil
}

func TestBatchBytesAndOversizedSingleton(t *testing.T) {
	c, _, transport := newHeldFrame(t)
	if err := tell(t.Context(), c, "first", nil); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, transport.frames)
	for i, size := range []int{40 << 10, 40 << 10, 1 << 10, 80 << 10, 1} {
		if err := tell(t.Context(), c, fmt.Sprint(i), make([]byte, size)); err != nil {
			t.Fatal(err)
		}
	}
	transport.release <- nil
	for _, count := range []int{1, 2, 1, 1} {
		frame := awaitValue(t, transport.frames)
		if len(frame.Items) != count {
			t.Fatalf("字节限制下批量=%d，期望%d", len(frame.Items), count)
		}
		if count > 1 && proto.Size(frame) > 64<<10 {
			t.Fatalf("合批超出字节限制：%d", proto.Size(frame))
		}
		transport.release <- nil
	}
}

func TestAcceptedTellOwnsPayloadAndSurvivesCallerCancel(t *testing.T) {
	c, s, transport := newHeldFrame(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	payload := []byte("first")
	if err := tell(ctx, c, "active", payload); err != nil {
		t.Fatal(err)
	}
	active := awaitValue(t, transport.frames)
	copy(payload, "later")
	if err := tell(ctx, c, "queued", payload); err != nil {
		t.Fatal(err)
	}
	copy(payload, "reuse")
	cancel()
	if got := string(active.GetItems()[0].GetDelivery().GetPayload()); got != "first" {
		t.Fatalf("复用缓冲区改变了正在发送的载荷：%q", got)
	}
	transport.release <- nil
	next := awaitValue(t, transport.frames)
	if len(next.Items) != 1 || string(next.Items[0].GetDelivery().GetPayload()) != "later" {
		t.Fatalf("排队载荷未保留提交时内容：%v", next)
	}
	transport.release <- nil
	waitOutstanding(t, s, 0)
	if err := s.ctx.Err(); err != nil {
		t.Fatalf("调用方取消影响了共享流：%v", err)
	}
}

type batchAdmissionReceiver struct{ messages chan string }

func (r *batchAdmissionReceiver) Call(context.Context, Delivery) (Result, error) {
	return Result{}, errors.New("unexpected unary")
}
func (r *batchAdmissionReceiver) CallStream(context.Context, Delivery) (Result, error) {
	return Result{}, errors.New("unexpected call")
}
func (r *batchAdmissionReceiver) SubmitStream(_ context.Context, d Delivery) error {
	r.messages <- d.MessageType
	if d.MessageType == "rejected" {
		return ErrDeliveryRejected
	}
	return nil
}

func TestReceivedBatchPreservesOrderAcrossAdmissionRejection(t *testing.T) {
	receiver := &batchAdmissionReceiver{messages: make(chan string, 3)}
	c := newBufferedStreamConnection(t, &deliveryService{callReceiver: receiver})
	flow, err := c.client.CallStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	frame := &rpcpb.StreamCallFrame{}
	for i, name := range []string{"one", "rejected", "three"} {
		frame.Items = append(frame.Items, &rpcpb.StreamCallRequest{Id: uint64(i + 1), OneWay: true, Delivery: &rpcpb.Delivery{Route: &rpcpb.Route{Kind: rpcpb.RouteKind_ROUTE_KIND_INSTANCE, InstanceId: "game"}, MessageType: name}})
	}
	if err := flow.Send(frame); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"one", "rejected", "three"} {
		select {
		case got := <-receiver.messages:
			if got != expected {
				t.Fatalf("顺序=%s，期望%s", got, expected)
			}
		case <-time.After(time.Second):
			t.Fatal("后续合法项未投递")
		}
	}
}

// 将取消精确放在 writer 持锁发布结果时；Context 仍使用真实取消信号。
type cancelAtCompletionContext struct {
	context.Context
	armed  *atomic.Bool
	cancel context.CancelFunc
}

func (ctx cancelAtCompletionContext) Err() error {
	if ctx.armed.Load() {
		ctx.cancel()
	}
	return ctx.Context.Err()
}
func TestCallCancellationAtSendCompletionReachesRemote(t *testing.T) {
	c, s, transport := newHeldFrame(t)
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	var armed atomic.Bool
	transport.afterSend = func() { armed.Store(true) }
	ctx := cancelAtCompletionContext{parent, &armed, cancel}
	result := startCall(ctx, c, "call", nil)
	awaitValue(t, transport.frames)
	transport.release <- nil
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("本地取消结果：%v", err)
	}
	select {
	case <-s.ctx.Done():
	case frame := <-transport.frames:
		if len(frame.Items) != 1 || !frame.Items[0].Cancel {
			t.Fatal("未发送取消控制")
		}
		transport.release <- nil
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Call 已返回取消，但远端既无取消控制也无流取消")
	}
}

func TestTellFailureDoesNotReplayAcceptedItems(t *testing.T) {
	c, old, transport := newHeldFrame(t)
	if err := tell(t.Context(), c, "active", nil); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, transport.frames)
	if err := tell(t.Context(), c, "queued", nil); err != nil {
		t.Fatal(err)
	}
	transport.release <- errors.New("发送失败")
	awaitValue(t, old.writerDone)
	if err := tell(t.Context(), c, "new", nil); err != nil {
		t.Fatal(err)
	}
	frame := awaitValue(t, transport.frames)
	if len(frame.Items) != 1 || frame.Items[0].GetDelivery().GetMessageType() != "new" {
		t.Fatalf("断流后重投了旧项：%v", frame)
	}
	transport.release <- nil
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-transport.frames:
		t.Fatalf("多余重投：%v", frame)
	default:
	}
}

func TestCloseDrainsAcceptedTells(t *testing.T) {
	c, _, transport := newHeldFrame(t)
	if err := tell(t.Context(), c, "active", nil); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, transport.frames)
	if err := tell(t.Context(), c, "queued", nil); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 2)
	go func() { closed <- c.Close() }()
	deadline := time.Now().Add(time.Second)
	for {
		c.streamMu.Lock()
		closing := c.closed
		c.streamMu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("连接未进入关闭")
		}
		time.Sleep(time.Millisecond)
	}
	if err := tell(t.Context(), c, "late", nil); !errors.Is(err, ErrSenderClosed) {
		t.Fatalf("关闭后接纳了新 Tell：%v", err)
	}
	go func() { closed <- c.Close() }()
	// 传输替身复用真实 ClientConn 作为关闭信号；第二次关闭也必须等待首个排水。
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if c.connection.WaitForStateChange(ctx, connectivity.Idle) {
		t.Fatal("并发 Close 提前关闭了底层 ClientConn")
	}
	transport.release <- nil
	frame := awaitValue(t, transport.frames)
	if len(frame.Items) != 1 || frame.Items[0].GetDelivery().GetMessageType() != "queued" {
		t.Fatalf("关闭前已接纳的 Tell 未发送：%v", frame)
	}
	transport.release <- nil
	for range 2 {
		if err := awaitValue(t, closed); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSenderCloseTellDrainResult(t *testing.T) {
	writeErr := errors.New("上行写出失败")
	for _, tc := range []struct {
		name string
		want error
	}{{"写出失败", writeErr}, {"排水超时", context.DeadlineExceeded}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, stream, wire := newHeldFrame(t)
				sender, err := NewSender(senderTestDirectory(t), &senderDialerFake{connection: &targetConnection{c, []*grpcConnection{c}}})
				if err != nil {
					t.Fatal(err)
				}
				if err := sender.TellStream(t.Context(), Delivery{Route: ServiceRoute("game"), MessageType: "active"}); err != nil {
					t.Fatal(err)
				}
				<-wire.frames
				closed := make(chan error, 2)
				for range 2 {
					go func() { closed <- sender.Close() }()
				}
				synctest.Wait()
				if tc.want == context.DeadlineExceeded {
					<-wire.canceled
				}
				wire.release <- writeErr
				for range 2 {
					if err := <-closed; !errors.Is(err, tc.want) {
						t.Errorf("Close = %v，希望匹配 %v", err, tc.want)
					}
				}
				if err := sender.Close(); !errors.Is(err, tc.want) {
					t.Errorf("重复 Close = %v，希望匹配 %v", err, tc.want)
				}
				select {
				case <-stream.writerDone:
				default:
					t.Fatal("关闭返回时写协程尚未退出")
				}
			})
		})
	}
}
