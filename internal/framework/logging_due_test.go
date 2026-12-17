package framework

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	duelog "github.com/dobyte/due/v2/log"
	txlog "github.com/ngnl47/tx/log"
)

type processLogOutput struct {
	bytes.Buffer
	closed bool
}

func (out *processLogOutput) Close() error {
	out.closed = true
	return nil
}

func TestDueLogSharesProcessOutput(t *testing.T) {
	var output processLogOutput
	if err := configureLogger(LogConfig{Level: "info", Format: "json", Output: &output}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { txlog.SetDefault(nil) })
	release := txlog.BindResource(slog.String("instance_id", "process-1"))
	txlog.Debug("不可见")
	duelog.Debugf("不可见 %d", 1)
	txlog.Info("启动", "level", 7)
	duelog.Infof("连接 %d", 42)
	duelog.Warn("连接关闭")
	duelog.Errorf("投递失败 %d", 42)
	duelog.Panic("处理异常")
	duelog.Close()
	if output.closed {
		t.Fatal("Due 关闭了宿主的输出资源")
	}
	txlog.Error("关闭结果")
	release()
	lines := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\n")
	expected := []struct {
		level, msg, logger string
		stack              bool
	}{
		{"INFO", "启动", "", false},
		{"INFO", "连接 42", "due", false},
		{"WARN", "连接关闭", "due", false},
		{"ERROR", "投递失败 42", "due", true},
		{"ERROR", "处理异常", "due", true},
		{"ERROR", "关闭结果", "", false},
	}
	if len(lines) != len(expected) {
		t.Fatalf("共用出口应有 %d 条，实际 %d 条 %s", len(expected), len(lines), output.String())
	}
	source := regexp.MustCompile(`^framework/logging_due_test\.go:\d+$`)
	for i, line := range lines {
		var event struct {
			Level, Message, Logger, Source string
			InstanceID                     string `json:"instance_id"`
			Attrs                          map[string]any
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		want := expected[i]
		if event.InstanceID != "process-1" {
			t.Errorf("%s 缺少进程身份", want.msg)
		}
		if event.Message != want.msg || event.Level != want.level || event.Logger != want.logger ||
			!source.MatchString(event.Source) || strings.Count(line, `"source":`) != 1 {
			t.Errorf("事件内容或调用位置错误 %s", line)
		}
		stack, ok := event.Attrs["stack"].([]any)
		if ok != want.stack || (ok && (len(stack) == 0 || !strings.Contains(line, "TestDueLogSharesProcessOutput"))) {
			t.Errorf("堆栈策略错误 %s", line)
		}
		if event.Message == "启动" && event.Attrs["level"] != float64(7) {
			t.Errorf("调用方属性分组错误 %s", line)
		}
		if event.Message == "处理异常" && event.Attrs["kind"] != "panic" {
			t.Errorf("缺少 panic 类型 %s", line)
		}
	}
	output.Reset()
	txlog.Info("已释放")
	duelog.Info("已释放")
	if strings.Contains(output.String(), "instance_id") || strings.Count(output.String(), "已释放") != 2 {
		t.Error("释放资源后两个出口未恢复原始身份")
	}
}

func TestDueLogConsoleAndLevel(t *testing.T) {
	var output bytes.Buffer
	t.Cleanup(func() { txlog.SetDefault(nil) })
	for _, level := range []string{"debug", "warning", "error"} {
		output.Reset()
		if err := configureLogger(LogConfig{Level: level, Format: "console", Output: &output}); err != nil {
			t.Fatal(err)
		}
		duelog.Debug("调试")
		duelog.Warnf("告警 %d", 1)
		duelog.Error("异常")
		got := output.String()
		if strings.Contains(got, "[DEBUG]") != (level == "debug") || strings.Contains(got, "[WARN]") != (level != "error") ||
			!strings.Contains(got, "[ERROR] [framework/logging_due_test.go:") || !strings.Contains(got, `"logger":"due"`) {
			t.Errorf("级别 %s 的控制台输出错误 %q", level, got)
		}
	}
}

// 上一轮的重拨任务可能在下次启动时记录告警。切换期间允许落在任一出口，但只能写一次。
func TestDueLogRestart(t *testing.T) {
	var first, second bytes.Buffer
	t.Cleanup(func() { txlog.SetDefault(nil) })
	if err := configureLogger(LogConfig{Level: "warn", Output: &first}); err != nil {
		t.Fatal(err)
	}
	release := txlog.BindResource(slog.String("instance_id", "old"))
	logger := duelog.GetLogger()
	if logger.Enabled(t.Context(), slog.LevelDebug) {
		t.Fatal("Gate 在 Warn 下不应准备逐消息调试日志")
	}
	duelog.Close()

	var wg sync.WaitGroup
	wg.Go(func() { duelog.Warnf("重拨 %d", 42) })
	err := configureLogger(LogConfig{Level: "debug", Format: "json", Output: &second})
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(first.String()+second.String(), "重拨 42") != 1 {
		t.Fatal("重拨告警丢失或重复")
	}
	if logger != duelog.GetLogger() || !logger.Enabled(t.Context(), slog.LevelDebug) {
		t.Fatal("进程内应沿用同一个 Due 记录器并使用新级别")
	}
	unbind := txlog.BindResource(slog.String("instance_id", "new"))
	defer unbind()
	release()
	second.Reset()
	duelog.Debug("传输")
	txlog.Debug("业务")
	if strings.Count(second.String(), `"instance_id":"new"`) != 2 || strings.Contains(second.String(), "old") {
		t.Fatalf("旧清理影响了新出口或实例身份 %s", second.String())
	}
}

// 两个入口并发写入无锁 Writer，必须共用 Handler 的写锁。
func TestDueLogConcurrentWrites(t *testing.T) {
	for _, format := range []string{"json", "console"} {
		var output bytes.Buffer
		if err := configureLogger(LogConfig{Format: format, Output: &output}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { txlog.SetDefault(nil) })
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() { txlog.Info("业务", "i", i) })
			wg.Go(func() { duelog.Infof("传输 %d", i) })
		}
		wg.Wait()
		if strings.Count(output.String(), "\n") != 32 || strings.Count(output.String(), `"logger":"due"`) != 16 {
			t.Fatalf("%s 并发写入丢失事件 %s", format, output.String())
		}
	}
}

func TestDueLogFatal(t *testing.T) {
	if os.Getenv("TX_TEST_DUE_FATAL") == "1" {
		if err := configureLogger(LogConfig{Format: "json"}); err != nil {
			t.Fatal(err)
		}
		duelog.Fatalf("启动失败 %d", 42)
		return
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDueLogFatal$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "TX_TEST_DUE_FATAL=1")
	out, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("Fatal 退出结果 %v %q", err, out)
	}
	var event struct {
		Message, Level, Logger string
		Attrs                  map[string]any
	}
	if json.Unmarshal(out, &event) != nil || event.Message != "启动失败 42" || event.Level != "ERROR" ||
		event.Logger != "due" || event.Attrs["kind"] != "fatal" || event.Attrs["stack"] == nil {
		t.Fatalf("Fatal 输出错误 %s", out)
	}
	// Due 关闭初始化记录器时可能创建空文件。
	if data, err := os.ReadFile(filepath.Join(dir, "log", "due.log")); len(data) != 0 || (err != nil && !os.IsNotExist(err)) {
		t.Fatalf("不应同时写入 Due 文件 %v %q", err, data)
	}
}
