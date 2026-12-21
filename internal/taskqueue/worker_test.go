package taskqueue

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/ngnl47/tx/internal/metricstest"
	"github.com/ngnl47/tx/modules/tasks"
)

type taskMessage struct {
	jetstream.Msg
	data  []byte
	acked bool
}

func (m *taskMessage) Data() []byte                    { return m.data }
func (m *taskMessage) DoubleAck(context.Context) error { m.acked = true; return nil }

func TestProcessorWaitsForCompletion(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "completed", true: "failed"}[fail], func(t *testing.T) {
			data, err := json.Marshal(tasks.Message{UID: 1, Name: "custom.business", Payload: []byte{0, 255, 42}})
			if err != nil {
				t.Fatal(err)
			}
			msg := &taskMessage{data: data}
			entered := make(chan tasks.Message, 1)
			release := make(chan struct{})
			want := errors.New("业务失败")
			p := Processor{Timeout: time.Second, Handle: func(ctx context.Context, d tasks.Message) error {
				entered <- d
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if fail {
					return want
				}
				return nil
			}}
			done := make(chan error, 1)
			go func() { done <- p.Process(context.Background(), msg, time.Hour) }()
			d := <-entered
			if d.UID != 1 || d.Name != "custom.business" {
				t.Errorf("投递来源或业务名称错误: %+v", d)
			}
			if msg.acked {
				t.Error("业务完成前已经确认任务")
			}
			close(release)
			err = <-done
			if fail {
				if !errors.Is(err, want) || msg.acked {
					t.Fatalf("失败任务错误确认: %v ack=%v", err, msg.acked)
				}
			} else if err != nil || !msg.acked {
				t.Fatalf("成功任务未确认: %v ack=%v", err, msg.acked)
			}
		})
	}
}

type renewalFailure struct{ taskMessage }

func (*renewalFailure) InProgress() error { return errors.New("renew failed") }

// 续期失败不能冒充业务失败，也不阻止业务完成后确认。
func TestRenewalFailuresPreserveCompletion(t *testing.T) {
	metricstest.ExpectIncrease(t, `tx_taskqueue_errors_total{stage="renew"}`, 2)
	synctest.Test(t, func(t *testing.T) {
		msg := &renewalFailure{taskMessage{data: []byte("{}")}}
		p := Processor{Timeout: 5 * time.Second, Handle: func(context.Context, tasks.Message) error {
			time.Sleep(2500 * time.Millisecond)
			return nil
		}}
		if err := p.Process(t.Context(), msg, time.Second); err != nil || !msg.acked {
			t.Fatalf("续期失败后处理结果 %v，确认 %v", err, msg.acked)
		}
	})
}

// 已取消的 Handler 仍在使用业务依赖。消费循环退出后，首次排水必须保留等待责任。
func TestWorkerDrainWaitsForTimedOutHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buffered := make(chan jetstream.Msg, 1)
		sub := &taskIterator{next: func() (jetstream.Msg, error) {
			msg, ok := <-buffered
			if !ok {
				return nil, jetstream.ErrMsgIteratorClosed
			}
			return msg, nil
		}}
		consumer := &preparedConsumerProbe{subscription: sub}
		info := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{
			Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute,
		}}
		release := make(chan struct{})
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		exited := make(chan struct{})
		prepared, err := Prepare(consumer, info, Processor{
			Timeout: time.Second,
			Handle: func(ctx context.Context, _ tasks.Message) error {
				defer close(exited)
				<-ctx.Done()
				<-release
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		worker, err := prepared.Open()
		if err != nil {
			t.Fatal(err)
		}
		worker.Start()
		worker.Quiesce()
		if !sub.drained {
			t.Fatal("未通知 SDK 停止拉取")
		}
		// 已经进入 SDK 缓冲的消息仍可在停领后交给回调。
		msg := &taskMessage{data: []byte("{}")}
		buffered <- msg
		close(buffered)
		<-worker.done
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := worker.WaitQuiesced(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Handler 尚未退出，排水返回 %v", err)
		}
		finish()
		if err := worker.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-exited:
		default:
			t.Fatal("排水返回早于 Handler 退出")
		}
		if msg.acked {
			t.Fatal("超时后的业务返回被错误确认")
		}
	})
}
