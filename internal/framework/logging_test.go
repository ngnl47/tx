package framework

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"

	txlog "github.com/ngnl47/tx/log"
)

func TestConfigureLoggerUsesLevelAndFormat(t *testing.T) {
	var output bytes.Buffer
	if err := configureLogger(LogConfig{Level: "warn", Format: "console", Output: &output}); err != nil {
		t.Fatalf("configureLogger returned error: %v", err)
	}
	t.Cleanup(func() { txlog.SetDefault(nil) })
	txlog.Info("hidden info")
	writeConsoleLogForTest()

	text := output.String()
	if strings.Contains(text, "hidden info") {
		t.Fatalf("log contains filtered info: %s", text)
	}
	pattern := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3} \[WARN\] \[framework/logging_test\.go:\d+\] (\{.*\})\n$`)
	match := pattern.FindStringSubmatch(text)
	if len(match) != 2 {
		t.Fatalf("console log = %q", text)
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(match[1]), &event); err != nil {
		t.Fatalf("decode console event: %v", err)
	}
	attrs, _ := event["attrs"].(map[string]any)
	if event["message"] != "visible warn" || event["logger"] != "worker" ||
		attrs["role_id"] != float64(1001) || attrs["error"] != "database unavailable" || attrs["message"] != "payload" {
		t.Fatalf("console event = %#v", event)
	}
}

func TestConfigureLoggerUsesJSONLines(t *testing.T) {
	var output bytes.Buffer
	if err := configureLogger(LogConfig{Level: "debug", Format: "json", Output: &output}); err != nil {
		t.Fatalf("configureLogger returned error: %v", err)
	}
	t.Cleanup(func() { txlog.SetDefault(nil) })
	txlog.Debug("visible debug", "level", 13, "msg", "details", "attrs", true, "error", errors.New("database unavailable"))

	lines := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("JSON log lines = %d, want one: %q", len(lines), output.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("decode JSON log: %v", err)
	}
	attrs, _ := event["attrs"].(map[string]any)
	if event["level"] != "DEBUG" || event["message"] != "visible debug" || attrs["level"] != float64(13) ||
		attrs["msg"] != "details" || attrs["attrs"] != true || attrs["error"] != "database unavailable" {
		t.Fatalf("JSON event = %#v", event)
	}
	source, ok := event["source"].(string)
	if !ok || !regexp.MustCompile(`^framework/logging_test\.go:\d+$`).MatchString(source) {
		t.Fatalf("JSON source = %#v", event["source"])
	}
	if _, ok := event["time"].(string); !ok {
		t.Fatalf("JSON time = %#v", event["time"])
	}
}

func writeConsoleLogForTest() {
	txlog.NewLogger("worker").Warn("visible warn", "role_id", int64(1001), "error", errors.New("database unavailable"), "message", "payload")
}

func TestConfigureLoggerRejectsInvalidConfig(t *testing.T) {
	if err := configureLogger(LogConfig{Level: "trace"}); err == nil || !strings.Contains(err.Error(), "log level") {
		t.Fatalf("level error = %v, want log level error", err)
	}
	if err := configureLogger(LogConfig{Format: "xml"}); err == nil || !strings.Contains(err.Error(), "log format") {
		t.Fatalf("format error = %v, want log format error", err)
	}
}

// 上一轮的重拨任务可能在下次启动时记录告警。切换期间允许落在任一出口，但只能写一次。
func TestLogRestart(t *testing.T) {
	var first, second bytes.Buffer
	t.Cleanup(func() { txlog.SetDefault(nil) })
	if err := configureLogger(LogConfig{Level: "warn", Output: &first}); err != nil {
		t.Fatal(err)
	}
	release := txlog.BindResource(slog.String("instance_id", "old"))
	logger := txlog.NewLogger("unary")
	if txlog.Default().Enabled(t.Context(), slog.LevelDebug) {
		t.Fatal("Warn 下不应启用调试日志")
	}

	var wg sync.WaitGroup
	wg.Go(func() { logger.Warn("重拨 42") })
	err := configureLogger(LogConfig{Level: "debug", Format: "json", Output: &second})
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(first.String()+second.String(), "重拨 42") != 1 {
		t.Fatal("重拨告警丢失或重复")
	}
	if !txlog.Default().Enabled(t.Context(), slog.LevelDebug) {
		t.Fatal("进程重启未使用新级别")
	}
	unbind := txlog.BindResource(slog.String("instance_id", "new"))
	release()
	second.Reset()
	logger.Debug("传输")
	txlog.Debug("业务")
	if strings.Count(second.String(), `"instance_id":"new"`) != 2 || strings.Contains(second.String(), "old") {
		t.Fatalf("旧清理影响了新出口或实例身份 %s", second.String())
	}
	unbind()
	second.Reset()
	logger.Debug("已解除")
	if !strings.Contains(second.String(), "已解除") || strings.Contains(second.String(), "instance_id") {
		t.Fatalf("解除实例身份后应保留本轮日志出口 %s", second.String())
	}
}

// 默认和命名记录器并发写入无锁 Writer，必须共用 Handler 的写锁。
func TestLogConcurrentWrites(t *testing.T) {
	for _, format := range []string{"json", "console"} {
		var output bytes.Buffer
		if err := configureLogger(LogConfig{Format: format, Output: &output}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { txlog.SetDefault(nil) })
		release := txlog.BindResource(slog.String("instance_id", "shared"))
		logger := txlog.NewLogger("unary")
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() { txlog.Info("业务", "i", i) })
			wg.Go(func() { logger.Info("传输", "i", i) })
		}
		wg.Wait()
		release()
		text := output.String()
		if strings.Count(text, "\n") != 32 || strings.Count(text, `"logger":"unary"`) != 16 || strings.Count(text, `"instance_id":"shared"`) != 32 {
			t.Fatalf("%s 并发写入丢失事件或实例身份 %s", format, text)
		}
	}
}
