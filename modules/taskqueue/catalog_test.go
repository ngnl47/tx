package taskqueue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	queue "github.com/ngnl47/tx/internal/taskqueue"
	"github.com/ngnl47/tx/modules/tasks"
)

// 部署时长只在构造消费模组时解析，进入运行期后按 time.Duration 使用。
func TestConsumerTimeoutOptions(t *testing.T) {
	o := ConsumerOptions{
		Consumer: "worker", DeadLetter: "dead", Timeout: " 350ms ",
		Handle: func(context.Context, tasks.Message) error { return nil },
	}
	m, err := newConsumer(o)
	if err != nil || m.processor.Timeout != 350*time.Millisecond {
		t.Fatalf("消费期限转换失败: %v", err)
	}
	for _, timeout := range []string{"", "bad", "-1s", "0s"} {
		o.Timeout = timeout
		if _, err := newConsumer(o); err == nil {
			t.Errorf("接受无效消费期限 %q", o.Timeout)
		}
	}
}

type inputProbe struct {
	jetstream.Consumer
	iterator pendingIterator
	err      error
}

type pendingIterator struct {
	jetstream.MessagesContext
	stopped bool
}

func (p *inputProbe) Messages(...jetstream.PullMessagesOpt) (jetstream.MessagesContext, error) {
	return &p.iterator, p.err
}
func (p *pendingIterator) Stop() { p.stopped = true }

// 补漏订阅已打开，普通消费打开失败，宿主的回滚仍会停止已取得的订阅。
func TestConsumerPartialOpenRollback(t *testing.T) {
	events := new(inputProbe)
	primary := &inputProbe{err: errors.New("打开失败")}
	info := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{Durable: "worker", AckWait: time.Second, AckPolicy: jetstream.AckExplicitPolicy}}
	m := new(consumer)
	var err error
	m.primary, err = queue.Prepare(primary, info, queue.Processor{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	m.recovery, err = queue.PrepareRecovery(events, info, queue.Recovery{}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := m.OpenInput(ctx); !errors.Is(err, primary.err) {
		t.Fatalf("普通消费订阅错误未上交: %v", err)
	}
	if err := m.Quiesce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.WaitQuiesced(ctx); err != nil || !events.iterator.stopped {
		t.Fatalf("等待未启动的循环或遗漏补漏订阅: %v", err)
	}
}
