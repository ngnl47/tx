package framework

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// 等待工作期限到期，再放行原回调。进程收尾不得提前返回、重开写回或销毁存储。
func TestRunWaitsForExpiredFlush(t *testing.T) {
	expired, release := make(chan struct{}), make(chan struct{})
	var flushes, stops atomic.Int32
	store := &cleanupTestCMod{id: "storage", stop: func(context.Context) error { stops.Add(1); return nil }}
	cfg := Config{AppID: "flush-deadline", Runtime: RuntimeConfig{Lifecycle: LifecycleConfig{DrainTimeout: 100 * time.Millisecond}}}
	app, err := New(cfg, WithCMod(store), WithService(flushTestService{
		testService: testService{spec: Spec{Name: "world", Requires: []CModID{"storage"}}},
		flush: func(ctx context.Context) error {
			if flushes.Add(1) > 1 {
				return nil
			}
			<-ctx.Done()
			close(expired)
			<-release
			return ctx.Err()
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"world"}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- app.stopAfterRun() }()
	select {
	case <-expired:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("写回未收到总期限")
	}
	select {
	case err := <-done:
		close(release)
		t.Fatalf("原写回未返回，进程收尾已结束 %v", err)
	default:
	}
	close(release)
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) || stops.Load() != 0 || flushes.Load() != 1 {
		t.Fatalf("写回超时 %v，写回 %d，释放 %d", err, flushes.Load(), stops.Load())
	}
	if err = app.Stop(t.Context()); err != nil || stops.Load() != 1 || flushes.Load() != 2 {
		t.Fatal("显式重试未完成收尾", err)
	}
}

// 真实进程入口消费 Run 的错误，失败日志和退出码必须保留写回原因。
func TestRunProcessExit(t *testing.T) {
	if mode := os.Getenv("TX_SHUTDOWN_CHILD"); mode != "" {
		ctx, cancel := context.WithCancel(context.Background())
		app, err := New(Config{AppID: "exit-contract"}, WithService(flushTestService{
			testService: testService{spec: Spec{Name: "world"}, start: func(Context) error { time.AfterFunc(10*time.Millisecond, cancel); return nil }},
			flush: func(context.Context) error {
				if mode == "failure" {
					return errors.New("bucket=17 mongo unavailable")
				}
				return nil
			},
		}))
		if err == nil {
			err = app.Run(ctx, RunOptions{Services: []string{"world"}})
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	for _, mode := range []string{"success", "failure"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunProcessExit$")
			cmd.Env = append(os.Environ(), "TX_SHUTDOWN_CHILD="+mode)
			output, err := cmd.CombinedOutput()
			if mode == "success" {
				if err != nil {
					t.Fatalf("%v: %s", err, output)
				}
				return
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), "bucket=17 mongo unavailable") || !strings.Contains(string(output), "服务关闭失败") {
				t.Fatalf("err=%v output=%s", err, output)
			}
		})
	}
}

func TestStopSharesOneDeadlineAcrossStages(t *testing.T) {
	var deadlines []time.Time
	record := func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("没有关闭期限")
		}
		deadlines = append(deadlines, deadline)
		return nil
	}
	mod := &cleanupTestCMod{id: "store", drain: record, stop: record}
	app, err := New(Config{AppID: "one-deadline"}, WithCMod(mod), WithService(flushTestService{testService: testService{spec: Spec{Name: "world", Requires: []CModID{"store"}}, stop: record}, flush: record}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"world"}}); err != nil {
		t.Fatal(err)
	}
	if err = app.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(deadlines) != 4 {
		t.Fatalf("stages=%d", len(deadlines))
	}
	for _, d := range deadlines[1:] {
		if !d.Equal(deadlines[0]) {
			t.Fatalf("关闭阶段延长期限: %v", deadlines)
		}
	}
}

// reportFatal 的 Stop 可以先于 Run 醒来完成；此时只复用缓存结果，不再读取已清空宿主。
func TestRunJoinsCompletedStop(t *testing.T) {
	failure := errors.New("service stop failed")
	var stops int
	app, err := New(Config{AppID: "already-stopped"}, WithService(testService{spec: Spec{Name: "game"}, stop: func(context.Context) error { stops++; return failure }}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"game"}}); err != nil {
		t.Fatal(err)
	}
	if err = app.Stop(t.Context()); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err = app.stopAfterRun(); !errors.Is(err, failure) || stops != 1 {
		t.Fatalf("err=%v stops=%d", err, stops)
	}
}
