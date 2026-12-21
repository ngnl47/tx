package framework

import (
	"context"
	"errors"
	"testing"

	"github.com/ngnl47/tx/lifecycle"
)

type flushTestService struct {
	testService
	flush func(context.Context) error
}

func (s flushTestService) Flush(ctx context.Context) error { return s.flush(ctx) }

// 服务持久化失败必须保留运行时，下一次 Stop 重试成功后才释放服务。
func TestServiceFlushFailureRetainsRuntime(t *testing.T) {
	attempts, stops, stableFlushes := 0, 0, 0
	failure := errors.New("持久化失败")
	app, err := New(Config{AppID: "service-flush"}, WithService(flushTestService{
		testService: testService{spec: Spec{Name: "world"}, stop: func(context.Context) error { stops++; return nil }},
		flush: func(context.Context) error {
			attempts++
			if attempts == 1 {
				return failure
			}
			return nil
		},
	}), WithService(flushTestService{
		testService: testService{spec: Spec{Name: "stable"}},
		flush:       func(context.Context) error { stableFlushes++; return nil },
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"world", "stable"}}); err != nil {
		t.Fatal(err)
	}
	if err = app.Stop(t.Context()); !errors.Is(err, failure) || stops != 0 || app.Context() == nil {
		t.Fatalf("失败未保留资源：%v stops=%d", err, stops)
	}
	if err = app.Stop(t.Context()); err != nil || stops != 1 || attempts != 2 || stableFlushes != 1 {
		t.Fatalf("重试失败：%v attempts=%d stops=%d stable=%d", err, attempts, stops, stableFlushes)
	}
}

// 服务已开放，但在首个输入登记前取消启动。没有输入也必须在最终写回前封口并等待服务。
func TestRollbackAfterServiceOpenedBeforeFirstInput(t *testing.T) {
	drained := false
	registry, err := newRegistry(flushTestService{
		testService: testService{spec: Spec{Name: "game"}, drain: func(context.Context) error { drained = true; return nil }},
		flush: func(context.Context) error {
			if !drained {
				return errors.New("服务排水前执行最终写回")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	root := lifecycle.NewWaitGroupContext(t.Context())
	defer func() { root.Cancel(); root.Wait() }()
	rt := &runtime{lifecycle: root}
	app := &Server{runtime: rt, host: newServiceHost(registry, rt)}
	app.cmodHost = newCModHost(app, nil)
	if err := app.cmodHost.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := app.host.start([]string{"game"}); err != nil {
		t.Fatal(err)
	}
	if err := app.finishWork(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}

// 后续服务启动失败时，前一个监听可能已启动，即使本批从未开放外部准入。
func TestStartupRollbackDrainsListenerBeforeFlush(t *testing.T) {
	failed := errors.New("后续服务启动失败")
	drained, flushed := false, false
	gate := flushTestService{
		testService: testService{spec: Spec{Name: "gate"}, drain: func(context.Context) error { drained = true; return nil }},
		flush: func(context.Context) error {
			if !drained {
				t.Error("退役会话前尚未关闭接入")
			}
			flushed = true
			return nil
		},
	}
	game := phasedService{testService: testService{spec: Spec{Name: "game"}}, initHook: func(Context) error { return nil }, startHook: func(context.Context) error { return failed }}
	app, err := New(Config{AppID: "rollback-gate"}, WithService(gate, game))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"gate", "game"}}); !errors.Is(err, failed) || !drained || !flushed {
		t.Fatalf("回滚未完成 %v, drain=%v, flush=%v", err, drained, flushed)
	}
}
