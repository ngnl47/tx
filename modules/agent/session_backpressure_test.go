package agent

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/ngnl47/tx/modules/msgq"
)

// 可控 Write gate 验证正式循环的接收顺序，不代表真实 Socket 的缓冲行为。
func TestWriteDownMsgsWaitsForWriteBeforeNextRecv(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client := &streamOnlySessionClient{down: make(chan msgq.FetchResult, 3)}
		for seq := int64(1); seq <= 3; seq++ {
			client.down <- msgq.FetchResult{Seq: seq, Payload: testDownPacket("down")}
		}
		stream := &countedDownMailbox{streamOnlyMailboxSession: &streamOnlyMailboxSession{client: client, ctx: ctx}}
		release := make(chan struct{})
		transport := &gatedDownTransport{Transport: newInitializingSessionTransport(), writing: make(chan struct{}), release: release}
		writer := sessionFrameWriter{transport: transport}
		var written atomic.Int64
		done := make(chan error, 1)
		go func() { done <- (&Server{}).writeDownMsgs(ctx, stream, &writer, &written) }()
		<-transport.writing
		synctest.Wait()
		if stream.calls != 1 || stream.completed != 1 || written.Load() != 0 || len(transport.sent) != 0 {
			t.Fatalf("首条 Write 阻塞期间发生预读或提前完成: Recv调用=%d 完成=%d written=%d sent=%v", stream.calls, stream.completed, written.Load(), transport.sent)
		}
		close(release)
		synctest.Wait()
		if !reflect.DeepEqual(transport.sent, []int64{1, 2, 3}) || written.Load() != 3 || stream.completed != 3 {
			t.Fatalf("释放后未依次写完三条: sent=%v written=%d Recv完成=%d", transport.sent, written.Load(), stream.completed)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("取消后未退出正式循环: %v", err)
		}
	})
}

type countedDownMailbox struct {
	*streamOnlyMailboxSession
	calls, completed int
}

func (stream *countedDownMailbox) Recv() (msgq.FetchResult, error) {
	stream.calls++
	message, err := stream.streamOnlyMailboxSession.Recv()
	if err == nil {
		stream.completed++
	}
	return message, err
}

type gatedDownTransport struct {
	Transport
	writing chan struct{}
	release <-chan struct{}
	sent    []int64
}

func (transport *gatedDownTransport) Write(ctx context.Context, frame Frame) error {
	if frame.Seq == 1 {
		close(transport.writing)
		select {
		case <-transport.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	transport.sent = append(transport.sent, frame.Seq)
	return nil
}
