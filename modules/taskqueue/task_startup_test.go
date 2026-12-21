package taskqueue_test

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	queue "github.com/ngnl47/tx/internal/taskqueue"
	"github.com/ngnl47/tx/modules/taskqueue"
	"github.com/ngnl47/tx/modules/tasks"
	"github.com/ngnl47/tx/server"
)

// 只创建本测试拥有的临时流，直接验证真实 CMod 的准备阶段，不启动业务或集群。
func TestTaskRecoveryPolicyFailsDuringCModPreparation(t *testing.T) {
	url := os.Getenv("TX_ACTORTRIAL_NATS_URL")
	if url == "" {
		t.Skip("需要本地 JetStream")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	owner := rand.Text()
	name := "TX_STARTUP_" + owner
	source := trialStream(t, ctx, js, owner, name, name, jetstream.WorkQueuePolicy)
	trialStream(t, ctx, js, owner, name+"_dead", name+".dead", jetstream.LimitsPolicy)
	events := trialStream(t, ctx, js, owner, name+"_events", queue.MaxDeliverySubject(name, "worker"), jetstream.WorkQueuePolicy)
	if _, err := source.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second, MaxDeliver: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := events.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "recovery", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second, MaxDeliver: 1}); err != nil {
		t.Fatal(err)
	}
	service := new(trialService)
	app := trialServer(t, service.registration("taskworker",
		taskqueue.StreamOptions{URL: url, Stream: name, Subject: name},
		taskqueue.ConsumerOptions{
			Consumer: "worker", DeadLetter: name + ".dead", Timeout: "1s",
			RecoveryStream: name + "_events", RecoveryConsumer: "recovery",
			Handle: func(context.Context, tasks.Message) error { return nil },
		},
	))
	if err := app.Start(ctx, server.RunOptions{Services: []string{"taskworker"}}); err == nil || !strings.Contains(err.Error(), "without max deliver") || service.provider != nil {
		t.Fatalf("恢复策略应在业务初始化前拒绝: %v", err)
	}
}

// 预先积压的任务只有一次投递机会。打开后直接回滚，不得发出拉取或消耗投递次数。
func TestTaskInputRollbackBeforePublication(t *testing.T) {
	url := os.Getenv("TX_ACTORTRIAL_NATS_URL")
	if url == "" {
		t.Skip("需要本地 JetStream")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	owner := rand.Text()
	name := "TX_ROLLBACK_" + owner
	source := trialStream(t, ctx, js, owner, name, name, jetstream.WorkQueuePolicy)
	consumer, err := source.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second, MaxDeliver: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(ctx, name, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	prepared, err := queue.Prepare(consumer, consumer.CachedInfo(), queue.Processor{
		Timeout: time.Second,
		Handle:  func(context.Context, tasks.Message) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := prepared.Open()
	if err != nil {
		t.Fatal(err)
	}
	// 同一连接按顺序向服务端查询，避免关闭订阅先于已发出的拉取抵达。
	info, err := consumer.Info(ctx)
	if err != nil || info.Delivered.Consumer != 0 || info.NumWaiting != 0 || info.NumPending != 1 {
		t.Errorf("准备订阅后提前拉取: %+v %v", info, err)
	}
	if err = worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	info, err = consumer.Info(ctx)
	if err != nil || info.Delivered.Consumer != 0 || info.NumWaiting != 0 || info.NumPending != 1 {
		t.Fatalf("开放前回滚消耗了任务: %+v %v", info, err)
	}
}
