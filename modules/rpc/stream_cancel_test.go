package rpc

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	rpcpb "github.com/ngnl47/tx/modules/rpc/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// 用可控的传输阻塞检验调用者期限，不通过等待远端回执模拟 Send。
type blockedStreamClient struct {
	rpcpb.DeliveryServiceClient

	mu      sync.Mutex
	streams []*blockedClientStream

	entered     chan struct{}
	openRelease chan struct{}
	blockOpen   bool
}

func (c *blockedStreamClient) CallStream(ctx context.Context, _ ...grpc.CallOption) (rpcpb.DeliveryService_CallStreamClient, error) {
	if c.blockOpen {
		close(c.entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.openRelease:
			return nil, ErrSenderClosed
		}
	}
	s := &blockedClientStream{ctx: ctx, entered: c.entered, release: make(chan struct{})}
	c.mu.Lock()
	c.streams = append(c.streams, s)
	c.mu.Unlock()
	return s, nil
}
func (c *blockedStreamClient) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.streams {
		s.releaseOnce.Do(func() { close(s.release) })
	}
}

type blockedClientStream struct {
	grpc.ClientStream
	ctx context.Context

	// once 发布 entered，releaseOnce 发布 release，各自独立执行一次。
	entered     chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
	once        sync.Once
}

func (s *blockedClientStream) Send(r *rpcpb.StreamCallFrame) error {
	if r.GetItems()[0].GetDelivery().GetMessageType() != "blocked" {
		return nil
	}
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	case <-s.release:
		return nil
	}
}
func (s *blockedClientStream) Recv() (*rpcpb.StreamCallResponse, error) {
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func TestCallStreamSendCancellation(t *testing.T) {
	client := &blockedStreamClient{entered: make(chan struct{})}
	connection := &grpcConnection{client: client}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := startCall(ctx, connection, "blocked", nil)
	awaitValue(t, client.entered)
	cancel()
	if err := awaitValue(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("发送取消=%v", err)
	}
	if err := tell(t.Context(), connection, "new", nil); err != nil {
		t.Fatalf("新请求未建立新流：%v", err)
	}
	s, err := connection.getCallStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer s.fail(ErrSenderClosed)
	client.mu.Lock()
	n := len(client.streams)
	client.mu.Unlock()
	if n != 2 {
		t.Fatalf("流数量=%d，阻塞流必须失效且旧请求不得重投", n)
	}
}

func TestQueuedCallCancellationDoesNotCloseActiveSend(t *testing.T) {
	c, s, transport := newHeldFrame(t)
	if err := tell(t.Context(), c, "active", nil); err != nil {
		t.Fatal(err)
	}
	awaitValue(t, transport.frames)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := startCall(ctx, c, "waiting", nil)
	waitOutstanding(t, s, 2)
	cancel()
	if err := awaitValue(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("排队取消=%v", err)
	}
	if err := tell(t.Context(), c, "next", nil); err != nil {
		t.Fatal(err)
	}
	transport.release <- nil
	frame := awaitValue(t, transport.frames)
	if len(frame.Items) != 1 || frame.Items[0].GetDelivery().GetMessageType() != "next" {
		t.Fatalf("已取消的 Call 出现在后续帧中：%v", frame)
	}
	transport.release <- nil
	waitOutstanding(t, s, 0)
	if err := s.ctx.Err(); err != nil {
		t.Fatalf("排队取消关闭了活动流：%v", err)
	}
}

type openingTestStream struct {
	grpc.ClientStream
	ctx    context.Context
	frames chan<- *rpcpb.StreamCallFrame
}

func (s *openingTestStream) SendMsg(msg any) error {
	s.frames <- msg.(*rpcpb.StreamCallFrame)
	return nil
}

func (s *openingTestStream) RecvMsg(any) error {
	<-s.ctx.Done()
	return s.ctx.Err()
}

// 经正式 Sender、实例连接池和生成的 gRPC Client 发起 Tell，只控制底层建流的完成时机。
func TestSenderSharedStreamOpening(t *testing.T) {
	for _, closeDuringOpen := range []bool{false, true} {
		name := "首个请求超时"
		if closeDuringOpen {
			name = "建流期间关闭连接"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered := make(chan context.Context, 2)
				release := make(chan struct{})
				releaseOpen := sync.OnceFunc(func() { close(release) })
				defer releaseOpen()
				frames := make(chan *rpcpb.StreamCallFrame, 2)
				dialer, err := NewGRPCDialerWithConnections(1, insecure.NewCredentials(), grpc.WithStreamInterceptor(func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
					entered <- ctx
					if closeDuringOpen {
						// 模拟连接关闭后才返回的传输结果。
						<-release
					} else {
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-release:
						}
					}
					return &openingTestStream{ctx: ctx, frames: frames}, nil
				}))
				if err != nil {
					t.Fatal(err)
				}
				sender, err := NewSender(senderTestDirectory(t), dialer)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = sender.Close() })
				tell := func(ctx context.Context, name string) <-chan error {
					result := make(chan error, 1)
					go func() {
						result <- sender.TellStream(ctx, Delivery{Route: ServiceRoute("game"), MessageType: name})
					}()
					return result
				}
				short, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				first := tell(short, "first")
				openCtx := <-entered
				second := tell(t.Context(), "second")
				synctest.Wait()
				if closeDuringOpen {
					if err := sender.Close(); err != nil {
						t.Fatal(err)
					}
					if !errors.Is(openCtx.Err(), context.Canceled) {
						t.Fatal("关闭未取消底层建流")
					}
					for _, result := range []<-chan error{first, second} {
						if err := awaitValue(t, result); !errors.Is(err, ErrSenderClosed) {
							t.Fatalf("关闭期间请求返回 %v", err)
						}
					}
					releaseOpen()
				} else {
					if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("首请求返回 %v", err)
					}
					releaseOpen()
					if err := <-second; err != nil {
						t.Fatalf("首请求已超时，健康请求返回 %v", err)
					}
					frame := awaitValue(t, frames)
					if len(frame.Items) != 1 || frame.Items[0].GetDelivery().GetMessageType() != "second" {
						t.Fatalf("写出非预期请求 %v", frame)
					}
				}
				synctest.Wait()
				if len(entered) != 0 || len(frames) != 0 {
					t.Fatal("发生重复建流或多余写出")
				}
			})
		})
	}
}

// 同一负载分别使用内存传输替身与 gRPC，分别报告提交耗时和接纳比例。
func benchmarkTellAdmission(b *testing.B, c *grpcConnection) {
	ctx := b.Context()
	delivery := Delivery{Route: InstanceRoute("game"), MessageType: "bench", Payload: make([]byte, 128)}
	if err := c.TellStream(ctx, delivery); err != nil {
		b.Fatal(err)
	}
	accepted := 0
	b.ReportAllocs()
	for b.Loop() {
		err := c.TellStream(ctx, delivery)
		if err == nil {
			accepted++
		} else if !errors.Is(err, ErrTellQueueFull) {
			b.Fatal(err)
		}
	}
	b.ReportMetric(100*float64(accepted)/float64(b.N), "accepted-%")
}

func BenchmarkTellStreamSend(b *testing.B) {
	c := &grpcConnection{client: &blockedStreamClient{}}
	s, err := c.getCallStream(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	defer s.fail(ErrSenderClosed)
	benchmarkTellAdmission(b, c)
}

func TestStreamOpeningWaiterAndClose(t *testing.T) {
	client := &blockedStreamClient{entered: make(chan struct{}), openRelease: make(chan struct{}), blockOpen: true}
	transport, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	connection := &grpcConnection{client: client, connection: transport}
	done := make(chan error, 1)
	go func() {
		done <- connection.TellStream(t.Context(), Delivery{Route: InstanceRoute("game"), MessageType: "open"})
	}()
	<-client.entered
	t.Cleanup(func() { _ = connection.Close(); close(client.openRelease) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := connection.TellStream(ctx, Delivery{Route: InstanceRoute("game"), MessageType: "waiting"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("共享开流等待=%v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("等待者影响首个开流：%v", err)
	default:
	}
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrSenderClosed) {
			t.Fatalf("关闭后开流结果=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("关闭未中断开流")
	}
}
