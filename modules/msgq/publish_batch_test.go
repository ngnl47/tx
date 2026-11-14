package msgq

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type heldPublishBatch struct {
	grpc.BidiStreamingClient[msgqpb.PublishFrame, msgqpb.PublishRoleRejection]
	frames chan *msgqpb.PublishFrame
	allow  chan error
	ctx    context.Context
}

func (w *heldPublishBatch) Send(f *msgqpb.PublishFrame) error {
	select {
	case w.frames <- f:
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
	select {
	case err := <-w.allow:
		return err
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
}
func (w *heldPublishBatch) CloseSend() error { return nil }

func TestInstantPublishBatchBoundariesAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := &heldPublishBatch{ctx: ctx, frames: make(chan *msgqpb.PublishFrame, 1), allow: make(chan error, 1)}
	p := &grpcPublishStream{batch: w, ctx: ctx, cancel: cancel, items: make(chan grpcPublishItem, 256), done: make(chan struct{}), writerDone: make(chan struct{})}
	go p.writeLoop()
	send := func(id int64, n int) {
		t.Helper()
		if err := p.send(ctx, &msgqpb.PublishRequest{SessionId: id, Payload: make([]byte, n)}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(first int64, n int) {
		t.Helper()
		select {
		case f := <-w.frames:
			if len(f.Items) != n || (n > 1 && proto.Size(f) > 64<<10) {
				t.Fatalf("错误批大小 %d/%d", len(f.Items), proto.Size(f))
			}
			for i, item := range f.Items {
				if item.SessionId != first+int64(i) {
					t.Fatal("批内或跨批乱序")
				}
			}
		case <-ctx.Done():
			t.Fatal("等待写出超时")
		}
	}
	send(1, 0)
	check(1, 1)
	for i := int64(2); i <= 17; i++ {
		send(i, 10)
	}
	// 每项的元数据与 repeated 长度前缀占 10 字节。前两项编码后恰为 64 KiB；
	// 下一对载荷本身未超过预算，加上协议开销后要拆批。
	send(18, 32758)
	send(19, 32758)
	send(20, 32759)
	send(21, 32758)
	send(22, 66000)
	send(23, 10)
	p.mu.Lock()
	p.seal()
	p.mu.Unlock()
	for _, expected := range []struct {
		id int64
		n  int
	}{{2, 16}, {18, 2}, {20, 1}, {21, 1}, {22, 1}, {23, 1}} {
		w.allow <- nil
		check(expected.id, expected.n)
	}
	w.allow <- nil
	drain, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err := p.closeContext(drain); err != nil {
		t.Fatal(err)
	}
}
func TestFailedPublishBatchDoesNotReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	w := &heldPublishBatch{ctx: ctx, frames: make(chan *msgqpb.PublishFrame, 1), allow: make(chan error, 1)}
	p := &grpcPublishStream{batch: w, ctx: ctx, cancel: cancel, items: make(chan grpcPublishItem, 256), done: make(chan struct{}), writerDone: make(chan struct{})}
	for i := range 18 {
		if err := p.send(ctx, &msgqpb.PublishRequest{SessionId: int64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	go p.writeLoop()
	select {
	case f := <-w.frames:
		if len(f.Items) != 16 {
			t.Fatal(len(f.Items))
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	w.allow <- errors.New("模拟发送失败")
	select {
	case <-p.writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("写协程没有结束")
	}
	if len(w.frames) != 0 || len(p.items) != 0 || p.closeErr == nil {
		t.Fatal("断流后应丢弃尾部并退出")
	}
}

// 批内一条旧归属只触发该项拒绝，不能截断已接纳的后续消息。
func TestPublishBatchMixedRoleRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	store := &testSessionStore{}
	s, err := NewServer(ServerOptions{InstanceID: "msgq-a", Store: store, MaxBacklogMessages: 8})
	if err != nil {
		t.Fatal(err)
	}
	h := SessionHeader{RoleID: 47, SessionID: 10, ConnectionID: 1}
	if err = s.Init(ctx, InitRequest{Header: h}); err != nil {
		t.Fatal(err)
	}
	b, found, err := store.FindRole(ctx, h.RoleID)
	if err != nil || !found {
		t.Fatalf("角色绑定 %v, %v", found, err)
	}
	stream, err := startMailboxTestGRPC(t, s).client.PublishBatchStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.Send(&msgqpb.PublishFrame{Items: []*msgqpb.PublishRequest{
		{Kind: msgqpb.PublishRequest_KIND_SESSION, SessionId: h.SessionID, Payload: []byte("Notify")},
		{Kind: msgqpb.PublishRequest_KIND_ROLE, RoleId: b.RoleID, InstanceId: b.InstanceID, Generation: "stale", Payload: []byte("stale")},
		{Kind: msgqpb.PublishRequest_KIND_ROLE, RoleId: b.RoleID, InstanceId: b.InstanceID, Generation: b.Generation, Payload: []byte("Pong")},
	}}); err != nil {
		t.Fatal(err)
	}
	if err = stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || r.GetGeneration() != "stale" {
		t.Fatalf("旧归属拒绝 %v %v", r, err)
	}
	if _, err = stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	res, err := s.FetchSome(ctx, FetchSomeRequest{Header: h, Max: 8})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 2 || string(res.Messages[0].Payload) != "Notify" || string(res.Messages[1].Payload) != "Pong" || res.Messages[1].Seq != res.Messages[0].Seq+1 {
		t.Fatalf("邮箱顺序错误: %+v", res.Messages)
	}
}
