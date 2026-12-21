package tests

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/taskqueue"
	"github.com/ngnl47/tx/modules/tasks"
	txruntime "github.com/ngnl47/tx/runtime"
	"github.com/ngnl47/tx/server"
)

// 部署端预建具备归属标记的工作流和独立死信流。应用只绑定，不负责部署与清理。
func assemblyStream(t *testing.T, js jetstream.JetStream, name, owner string, retention jetstream.RetentionPolicy) jetstream.Stream {
	t.Helper()
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: name, Subjects: []string{name}, Metadata: map[string]string{"owner": owner},
		Storage: jetstream.FileStorage, Retention: retention, Replicas: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("保留失败流", name)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		info, err := stream.Info(ctx)
		if err != nil || info.Config.Metadata["owner"] != owner {
			t.Errorf("无法确认流 %s 归属，保留现场 %v", name, err)
			return
		}
		if err := js.DeleteStream(ctx, name); err != nil {
			t.Error(err)
		}
	})
	return stream
}

type assemblyPublisher struct {
	CMods struct{ Publisher tasks.Publisher }
}

func (*assemblyPublisher) Init(context.Context) error { return nil }

func (p *assemblyPublisher) Start(ctx context.Context) error {
	return p.CMods.Publisher.Publish(ctx, tasks.Message{UID: 47, Name: "first"})
}

type assemblyConsumer struct {
	observer jetstream.Consumer
	provider txruntime.Provider
	enter    func() (func(), error)
	stopped  <-chan struct{}
	expired  chan error
	release  chan struct{}
	exited   chan struct{}
}

func (s *assemblyConsumer) Init(ctx context.Context) error {
	instance := server.ServiceContext(ctx)
	s.provider = instance.Runtime()
	s.enter = instance.Admission().Enter
	s.stopped = instance.Tasks().Done()
	return nil
}

// 上一服务已取得发布确认。全部服务启动完成前，连拉取请求都不应发出。
func (s *assemblyConsumer) Start(ctx context.Context) error {
	info, err := s.observer.Info(ctx)
	if err != nil {
		return err
	}
	if info.NumPending != 1 || info.Delivered.Consumer != 0 || info.NumWaiting != 0 {
		return fmt.Errorf("业务就绪前的消费状态异常 %+v", info)
	}
	return nil
}

func (s *assemblyConsumer) handleTask(ctx context.Context, msg tasks.Message) error {
	// 只有业务入口绑定本服务的授权，队列不依赖 Game，也不持有其 Provider。
	ctx = txruntime.Bind(ctx, s.provider)
	if txruntime.AppID(ctx) != "extensions" {
		err := errors.New("未取得消费实例身份")
		s.expired <- err
		return err
	}
	// 只探测准入状态，立即归还，避免让服务自身的等待掩盖队列漏等。
	leave, err := s.enter()
	if err != nil {
		s.expired <- err
		return err
	}
	leave()
	if msg.UID == 47 && msg.Name == "first" {
		return nil
	}
	if msg.UID != 47 || msg.Name != "slow" || ctx.Done() == nil {
		err := fmt.Errorf("任务输入或处理期限异常 %+v", msg)
		s.expired <- err
		return err
	}
	<-ctx.Done()
	s.expired <- ctx.Err()
	<-s.release
	close(s.exited)
	return nil
}

func TestProjectTaskQueueInput(t *testing.T) {
	url := os.Getenv("TX_ACTORTRIAL_NATS_URL")
	if url == "" {
		t.Skip("设置 TX_ACTORTRIAL_NATS_URL 验证项目模组与 JetStream 的接入")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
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
	name := "tx_assembly_" + owner
	dead := name + "_dead"
	source := assemblyStream(t, js, name, owner, jetstream.WorkQueuePolicy)
	assemblyStream(t, js, dead, owner, jetstream.LimitsPolicy)
	consumer, err := source.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "worker", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute, MaxAckPending: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	publisher := new(assemblyPublisher)
	worker := &assemblyConsumer{
		observer: consumer, expired: make(chan error, 1), release: make(chan struct{}), exited: make(chan struct{}),
	}
	stream := taskqueue.StreamOptions{URL: url, Stream: name, Subject: name}
	project := server.Project{CMods: taskqueue.Catalog()}
	app, err := project.New(server.Config{AppID: "extensions"}).Services(
		server.ServiceRegistration{
			Spec: server.ServiceSpec{
				Name: "publisher", Defaults: []cmod.Requirement{stream},
				Requires: []cmod.Requirement{cmod.Require("task-publisher")},
			},
			Instance: publisher,
		},
		server.ServiceRegistration{
			Spec: server.ServiceSpec{
				Name: "game", Defaults: []cmod.Requirement{stream},
				Requires: []cmod.Requirement{taskqueue.ConsumerOptions{
					Consumer: "worker", DeadLetter: dead, Timeout: "300ms",
					Handle: worker.handleTask,
				}},
			},
			Instance: worker,
		},
	).Build()
	if err != nil {
		t.Fatal(err)
	}
	release := sync.OnceFunc(func() { close(worker.release) })
	t.Cleanup(func() {
		release()
		if t.Failed() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := app.Stop(cleanup); err != nil {
				t.Error(err)
			}
		}
	})
	if err := app.Start(ctx, server.RunOptions{Services: []string{"publisher", "game"}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := publisher.CMods.Publisher.(interface{ Close() }); ok {
		t.Fatal("发布接口泄露了连接关闭权")
	}
	if err := publisher.CMods.Publisher.Publish(ctx, tasks.Message{UID: 47, Name: "slow"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-worker.expired:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	stop, end := context.WithTimeout(ctx, 80*time.Millisecond)
	err = app.Stop(stop)
	end()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Handler 尚未退出，关闭应超时并保留依赖，实际 %v", err)
	}
	select {
	case <-worker.stopped:
		t.Fatal("Handler 退出前已取消服务任务")
	default:
	}
	release()
	if err := app.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.exited:
	default:
		t.Fatal("关闭成功时 Handler 仍在执行")
	}
	// 第一条正常确认。第二条虽然迟到返回 nil，仍应留给 durable 重投。
	info, err := consumer.Info(ctx)
	if err != nil || info.AckFloor.Consumer != 1 || info.NumAckPending != 1 || info.Delivered.Consumer != 2 {
		t.Fatalf("消费确认边界异常 %+v %v", info, err)
	}
}
