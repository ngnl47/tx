package msgq

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestPublishStreamSendReturnsAfterLocalAdmission(t *testing.T) {
	publisher := &grpcPublishStream{items: make(chan grpcPublishItem, 1), done: make(chan struct{})}
	defer close(publisher.done)
	payload := []byte("before")
	request := &msgqpb.PublishRequest{
		Kind: msgqpb.PublishRequest_KIND_ROLE, SessionId: 47, RoleId: 1001,
		InstanceId: "msgq-a", Generation: "generation-1", Payload: payload,
	}
	result := make(chan error, 1)
	go func() {
		result <- publisher.send(context.Background(), request)
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("本地队列已接收，下行发布仍等待写协程")
	}
	copy(payload, "after!")
	request.InstanceId = "msgq-b"
	queued := (<-publisher.items).request
	if got := string(queued.GetPayload()); got != "before" {
		t.Fatalf("入队载荷 = %q，调用方修改不应影响待发送消息", got)
	}
	if queued.GetKind() != msgqpb.PublishRequest_KIND_ROLE ||
		queued.GetSessionId() != 47 || queued.GetRoleId() != 1001 ||
		queued.GetInstanceId() != "msgq-a" || queued.GetGeneration() != "generation-1" {
		t.Fatalf("入队消息未保留提交时的寻址字段: %v", queued)
	}
}

// 只测本地准入与载荷隔离，不把 gRPC 网络开销混入复制成本。
func BenchmarkPublishStreamLocalAdmission(b *testing.B) {
	publisher := &grpcPublishStream{items: make(chan grpcPublishItem, 1), done: make(chan struct{})}
	request := &msgqpb.PublishRequest{
		Kind: msgqpb.PublishRequest_KIND_ROLE, RoleId: 1001,
		InstanceId: "msgq-a", Generation: "generation-1", Payload: make([]byte, 128),
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := publisher.send(b.Context(), request); err != nil {
			b.Fatal(err)
		}
		<-publisher.items
	}
}

// 写入由测试控制，接收端永远不给关闭回执。
type heldPublishWriter struct {
	grpc.BidiStreamingClient[msgqpb.PublishFrame, msgqpb.PublishRoleRejection]
	ctx     context.Context
	frames  chan string
	release chan struct{}
}

func (w *heldPublishWriter) Send(frame *msgqpb.PublishFrame) error {
	select {
	case w.frames <- string(frame.Items[0].Payload):
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
	select {
	case <-w.release:
		return nil
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
}
func (w *heldPublishWriter) CloseSend() error { return nil }

func TestPublishWriterDrainsLocallyOrStopsAtDeadline(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		name := "local-close"
		if timeout {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := &heldPublishWriter{ctx: ctx, frames: make(chan string, 2), release: make(chan struct{})}
			pub := &grpcPublishStream{ctx: ctx, cancel: cancel, batch: w, items: make(chan grpcPublishItem, 2), done: make(chan struct{}), writerDone: make(chan struct{})}
			go pub.writeLoop()
			req := &msgqpb.PublishRequest{Payload: []byte("first")}
			if err := pub.send(ctx, req); err != nil {
				t.Fatal(err)
			}
			if first := <-w.frames; first != "first" {
				t.Fatal(first)
			}
			req.Payload = []byte("second")
			if err := pub.send(ctx, req); err != nil {
				t.Fatal(err)
			}
			if timeout {
				deadline, stop := context.WithTimeout(ctx, 20*time.Millisecond)
				defer stop()
				if err := pub.closeContext(deadline); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			} else {
				close(w.release)
				if err := pub.Close(); err != nil {
					t.Fatal(err)
				}
				if next := <-w.frames; next != "second" {
					t.Fatal(next)
				}
			}
			select {
			case <-pub.writerDone:
			case <-time.After(time.Second):
				t.Fatal("本地写协程未退出")
			}
			if err := pub.send(t.Context(), req); !errors.Is(err, ErrSenderClosed) {
				t.Fatalf("关闭后仍可发布：%v", err)
			}
		})
	}
}

// 两个关闭调用都要跨过同一条本地排水边界。
func TestConcurrentConnectionCloseWaitsForPublishDrain(t *testing.T) {
	cc, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c := &grpcConnection{connection: cc}
	var w *heldPublishWriter
	{
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		w = &heldPublishWriter{ctx: ctx, frames: make(chan string, 1), release: make(chan struct{})}
		pub := &grpcPublishStream{ctx: ctx, cancel: cancel, batch: w, items: make(chan grpcPublishItem, 1), done: make(chan struct{}), writerDone: make(chan struct{})}
		c.publisher.stream = pub
		go pub.writeLoop()
		if err := pub.send(ctx, &msgqpb.PublishRequest{}); err != nil {
			t.Fatal(err)
		}
		<-w.frames
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- c.Close() }()
	}

	select {
	case err := <-results:
		t.Fatalf("本地写出尚未结束，关闭提前返回: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(w.release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

func TestSenderClosePublishDrainResult(t *testing.T) {
	writeErr := errors.New("下行写出失败")
	for _, tc := range []struct {
		name string
		want error
	}{{"写出失败", writeErr}, {"排水超时", context.DeadlineExceeded}, {"写出期间对端结束接收", context.Canceled}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cc, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				wire := &heldPublishBatch{ctx: ctx, frames: make(chan *msgqpb.PublishFrame, 1), allow: make(chan error, 1)}
				pub := &grpcPublishStream{ctx: ctx, cancel: cancel, batch: wire, items: make(chan grpcPublishItem, 1), done: make(chan struct{}), writerDone: make(chan struct{})}
				c := &grpcConnection{connection: cc, publisher: publishLane{stream: pub}}
				go pub.writeLoop()
				sender, _, _ := newSenderForTest(t, &targetConnection{c, []*grpcConnection{c}}, SessionBinding{SessionID: 11, RoleID: 47, ConnectionID: 13, InstanceID: "msgq-a"})
				if err := sender.SendSession(t.Context(), 11, []byte("active")); err != nil {
					t.Fatal(err)
				}
				<-wire.frames
				closed := make(chan error, 2)
				for range 2 {
					go func() { closed <- sender.Close() }()
				}
				synctest.Wait()
				switch tc.want {
				case writeErr:
					wire.allow <- writeErr
				case context.Canceled:
					// 接收侧先收到 EOF，不能盖过正在写出的批次被取消的结果。
					pub.readLoop(func() (*msgqpb.PublishRoleRejection, error) { return nil, io.EOF })
				}
				for range 2 {
					if err := <-closed; !errors.Is(err, tc.want) {
						t.Errorf("Close = %v，希望匹配 %v", err, tc.want)
					}
				}
				if err := sender.Close(); !errors.Is(err, tc.want) {
					t.Errorf("重复 Close = %v，希望匹配 %v", err, tc.want)
				}
				select {
				case <-pub.writerDone:
				default:
					t.Fatal("关闭返回时写协程尚未退出")
				}
			})
		})
	}
}
