package taskqueue

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/ngnl47/tx/internal/metricstest"
	txlog "github.com/ngnl47/tx/log"
)

// 先完成校验再启动，不在业务开放后重复查询外部配置。
func TestPreparedConsumerSeparatesValidationFromConsumption(t *testing.T) {
	for _, recovery := range []bool{false, true} {
		t.Run(map[bool]string{false: "普通任务", true: "耗尽恢复"}[recovery], func(t *testing.T) {
			want := errors.New("consume failed")
			consumer := &preparedConsumerProbe{err: want}
			info := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second}}
			var prepared *PreparedConsumer
			var err error
			if recovery {
				prepared, err = PrepareRecovery(consumer, info, Recovery{}, time.Second)
			} else {
				prepared, err = Prepare(consumer, info, Processor{Timeout: time.Second})
			}
			if err != nil {
				t.Fatal(err)
			}
			if consumer.opened != 0 || consumer.queried != 0 {
				t.Fatal("准备阶段发生消费或重复查询")
			}
			if _, err := prepared.Open(); !errors.Is(err, want) {
				t.Fatalf("Open = %v", err)
			}
			if consumer.opened != 1 || consumer.queried != 0 {
				t.Fatal("打开订阅时不应查询配置或隐藏错误")
			}
		})
	}
}

type preparedConsumerProbe struct {
	jetstream.Consumer
	err             error
	opened, queried int
	subscription    jetstream.MessagesContext
}

func (p *preparedConsumerProbe) Info(context.Context) (*jetstream.ConsumerInfo, error) {
	p.queried++
	return nil, p.err
}
func (p *preparedConsumerProbe) Messages(_ ...jetstream.PullMessagesOpt) (jetstream.MessagesContext, error) {
	p.opened++
	return p.subscription, p.err
}

type taskIterator struct {
	next    func() (jetstream.Msg, error)
	drained bool
	stopped bool
}

func (i *taskIterator) Next(...jetstream.NextOpt) (jetstream.Msg, error) { return i.next() }
func (i *taskIterator) Drain()                                           { i.drained = true }
func (i *taskIterator) Stop()                                            { i.stopped = true }

func TestConsumeCountsFailuresWithoutPerTaskLogs(t *testing.T) {
	metricstest.ExpectIncrease(t, `tx_taskqueue_errors_total{stage="process"}`, 3)
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	remaining := 3
	sub := &taskIterator{next: func() (jetstream.Msg, error) {
		if remaining == 0 {
			return nil, jetstream.ErrMsgIteratorClosed
		}
		remaining--
		return &taskMessage{}, nil
	}}
	consumer := &preparedConsumerProbe{subscription: sub}
	prepared := PreparedConsumer{consumer: consumer, process: func(*Worker, jetstream.Msg) error { return errors.New("执行失败") }}
	worker, err := prepared.Open()
	if err != nil {
		t.Fatal(err)
	}
	worker.Start()
	if err := worker.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if output.Len() != 0 {
		t.Fatalf("逐任务输出共享失败 %s", output.String())
	}
}

// 心跳丢失后继续由同一迭代器拉取，消费者删除则结束并保留拉取错误。
func TestWorkerPullErrors(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	var pulls, processed int
	sub := &taskIterator{next: func() (jetstream.Msg, error) {
		pulls++
		switch pulls {
		case 1:
			return nil, jetstream.ErrNoHeartbeat
		case 2:
			return &taskMessage{}, nil
		case 3:
			return nil, jetstream.ErrConsumerDeleted
		default:
			return nil, jetstream.ErrMsgIteratorClosed
		}
	}}
	prepared := PreparedConsumer{consumer: &preparedConsumerProbe{subscription: sub}, process: func(*Worker, jetstream.Msg) error {
		processed++
		return nil
	}}
	worker, err := prepared.Open()
	if err != nil {
		t.Fatal(err)
	}
	worker.Start()
	if err := worker.WaitQuiesced(t.Context()); err != nil {
		t.Fatal(err)
	}
	if pulls != 3 || processed != 1 || !sub.stopped || !bytes.Contains(output.Bytes(), []byte(jetstream.ErrConsumerDeleted.Error())) {
		t.Fatalf("拉取异常未正确收尾: 拉取=%d 处理=%d 停止=%v 日志=%s", pulls, processed, sub.stopped, output.String())
	}
}
