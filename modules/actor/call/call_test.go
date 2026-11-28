package call

import (
	"context"
	"errors"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
)

type request struct {
	dueContext
	seq int32
}

func (r request) Seq() int32 { return r.seq }

func TestCallCancellationAndLateResult(t *testing.T) {
	var calls Calls
	ctx, cancel := context.WithCancel(t.Context())
	queued := make(chan *cluster.Message, 1)
	finished := make(chan error, 1)
	go func() {
		_, err := calls.Do(ctx, 7, []byte{1}, func(m *cluster.Message) error { queued <- m; return nil })
		finished <- err
	}()
	message := <-queued
	started, release, handled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		calls.Handle(request{seq: message.Seq}, func(c node.Context) ([]byte, error) {
			if c.Context() != ctx {
				t.Error("未保留原操作上下文")
			}
			close(started)
			<-release
			return []byte("late"), nil
		})
		close(handled)
	}()
	<-started
	cancel()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	<-handled

	// 已取消的等待不能被迟到消息复活，也不能污染下次调用。
	calls.Handle(request{seq: message.Seq}, func(node.Context) ([]byte, error) { t.Error("重复执行已失效调用"); return nil, nil })
	result, err := calls.Do(t.Context(), 7, nil, func(m *cluster.Message) error {
		calls.Handle(request{seq: m.Seq}, func(node.Context) ([]byte, error) { return []byte("next"), nil })
		return nil
	})
	if err != nil || string(result) != "next" {
		t.Fatalf("result=%s err=%v", result, err)
	}
}

func TestCallCancelledBeforeExecution(t *testing.T) {
	var calls Calls
	ctx, cancel := context.WithCancel(t.Context())
	_, err := calls.Do(ctx, 7, nil, func(m *cluster.Message) error {
		cancel()
		calls.Handle(request{seq: m.Seq}, func(node.Context) ([]byte, error) { t.Error("取消后仍开始执行"); return nil, nil })
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
