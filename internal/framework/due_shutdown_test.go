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

	"github.com/dobyte/due/v2"
	duecomponent "github.com/dobyte/due/v2/component"
	"github.com/dobyte/due/v2/etc"
)

// 实际 Container 会在 Close 尚未返回时进入 Destroy。存储必须等原调用返回。
func TestContainerDeadlineRetainsStorage(t *testing.T) {
	if err := etc.Set("etc.shutdownMaxWaitTime", time.Millisecond); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var stops, flushes atomic.Int32
	storage := &cleanupTestCMod{id: "storage", stop: func(context.Context) error { stops.Add(1); return nil }}
	app, err := New(Config{AppID: "container-deadline"}, WithCMod(storage), WithService(flushTestService{
		testService: testService{spec: Spec{Name: "world", Requires: []CModID{"storage"}}},
		flush: func(context.Context) error {
			flushes.Add(1)
			close(entered)
			<-release
			if stops.Load() != 0 {
				return errors.New("存储先于原 Flush 关闭")
			}
			return nil
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"world"}}); err != nil {
		t.Fatal(err)
	}
	group := &shutdownGroup{finish: func() error { return app.Stop(context.Background()) }, done: make(chan struct{})}
	observed := false
	container := due.NewContainer()
	container.Add(group, &destroyObserver{close: func() { <-entered }, destroy: func() {
		select {
		case <-group.done:
			t.Error("未释放写入前 Close 已返回")
		default:
		}
		if stops.Load() != 0 {
			t.Error("Container 超时提前释放了存储")
		}
		observed = true
		close(release)
	}})
	container.Serve(true)
	<-group.done
	if !observed || group.err != nil || flushes.Load() != 1 || stops.Load() != 1 {
		t.Fatalf("observed=%v error=%v flushes=%d stops=%d", observed, group.err, flushes.Load(), stops.Load())
	}
}

type destroyObserver struct {
	duecomponent.Base
	close, destroy func()
}

func (c *destroyObserver) Close()   { c.close() }
func (c *destroyObserver) Destroy() { c.destroy() }

// 真实进程入口消费 Run 的错误：失败日志和退出码不能被 due 的 void Close 吞掉。
func TestContainerProcessExit(t *testing.T) {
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
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestContainerProcessExit$")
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
func TestContainerJoinsCompletedStop(t *testing.T) {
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
	if err = app.closeWithContainer(); !errors.Is(err, failure) || stops != 1 {
		t.Fatalf("err=%v stops=%d", err, stops)
	}
}
