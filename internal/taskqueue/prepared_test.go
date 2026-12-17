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
			if consumer.consumed != 0 || consumer.queried != 0 {
				t.Fatal("准备阶段发生消费或重复查询")
			}
			if _, err := prepared.Start(); !errors.Is(err, want) {
				t.Fatalf("Start = %v", err)
			}
			if consumer.consumed != 1 || consumer.queried != 0 {
				t.Fatal("开始阶段不应查询配置或隐藏消费错误")
			}
		})
	}
}

type preparedConsumerProbe struct {
	jetstream.Consumer
	err               error
	consumed, queried int
	handle            jetstream.MessageHandler
}

func (p *preparedConsumerProbe) Info(context.Context) (*jetstream.ConsumerInfo, error) {
	p.queried++
	return nil, p.err
}
func (p *preparedConsumerProbe) Consume(handle jetstream.MessageHandler, _ ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	p.consumed++
	p.handle = handle
	return nil, p.err
}

func TestConsumeCountsFailuresWithoutPerTaskLogs(t *testing.T) {
	metricstest.ExpectIncrease(t, `tx_taskqueue_errors_total{stage="process"}`, 3)
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	consumer := &preparedConsumerProbe{}
	if _, err := consume(consumer, func(jetstream.Msg) error { return errors.New("执行失败") }); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		consumer.handle(&taskMessage{})
	}
	if output.Len() != 0 {
		t.Fatalf("逐任务输出共享失败 %s", output.String())
	}
}
