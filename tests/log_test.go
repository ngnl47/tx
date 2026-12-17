package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	txlog "github.com/ngnl47/tx/log"
	"go.opentelemetry.io/otel/trace"
)

func TestLogTraceCorrelation(t *testing.T) {
	var buf bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	named := txlog.NewLogger("rank")
	for _, flags := range []trace.TraceFlags{trace.FlagsSampled, 0} {
		sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: flags})
		ctx := trace.ContextWithSpanContext(t.Context(), sc)
		buf.Reset()
		txlog.WarnContext(ctx, "warn", "trace_id", "payload", "level", 13)
		named.ErrorContext(ctx, "error", "logger", "caller")
		txlog.InfoContext(ctx, "info")
		txlog.Error("background")
		dec := json.NewDecoder(&buf)
		for _, msg := range []string{"warn", "error", "info", "background"} {
			var event map[string]any
			if err := dec.Decode(&event); err != nil || event["msg"] != msg {
				t.Fatalf("解码日志 %v %v", event, err)
			}
			if msg == "info" || msg == "background" {
				if event["trace_id"] != nil || event["span_id"] != nil || event["trace_sampled"] != nil {
					t.Errorf("不应关联 %v", event)
				}
				continue
			}
			if event["trace_id"] != sc.TraceID().String() || event["span_id"] != sc.SpanID().String() || event["trace_sampled"] != sc.IsSampled() {
				t.Errorf("没有保留现有链路身份和采样决定 %v", event)
			}
			attrs, _ := event["attrs"].(map[string]any)
			if msg == "warn" && (attrs["trace_id"] != "payload" || attrs["level"] != float64(13)) || msg == "error" && (event["logger"] != "rank" || attrs["logger"] != "caller") {
				t.Errorf("调用方字段越界 %v", event)
			}
		}
	}
}

func TestLogDefaultLoggerCanBeReplaced(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	defer txlog.SetDefault(nil)
	saved := txlog.Default()
	txlog.SetDefault(nil)
	if txlog.Default() == nil {
		t.Fatal("重置后缺少默认记录器")
	}
	txlog.SetDefault(saved)
	txlog.Default().Error("save failed", slog.Int64("id", 1001), slog.String("err", "temporary"))

	var event map[string]any
	if err := json.Unmarshal(output.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	attrs, _ := event["attrs"].(map[string]any)
	if event["level"] != "ERROR" || event["msg"] != "save failed" || attrs["id"] != float64(1001) || attrs["err"] != "temporary" {
		t.Fatalf("恢复默认记录器后属性层级错误 %s", output.String())
	}
}

func TestLogPackageLevelShortcutsUseDefaultLogger(t *testing.T) {
	handler := &recordingSlogHandler{}
	txlog.SetDefault(slog.New(handler))
	defer txlog.SetDefault(nil)

	txlog.Error("save failed", "id", int64(1001), "err", "temporary")

	records := handler.Records()
	if len(records) != 1 {
		t.Fatalf("records = %#v, want one", records)
	}
	record := records[0]
	if record.Level != slog.LevelError || record.Message != "save failed" {
		t.Fatalf("record = %#v, want error save failed", record)
	}
	if !recordHasInt64Attr(record, "id", 1001) || !recordHasStringAttr(record, "err", "temporary") {
		t.Fatalf("record attrs = %#v", recordAttrs(record))
	}
	frame, _ := runtime.CallersFrames([]uintptr{record.PC}).Next()
	if !strings.HasSuffix(filepath.ToSlash(frame.File), "/tests/log_test.go") {
		t.Fatalf("record source = %s, want tests/log_test.go", frame.File)
	}
}

func TestLogNamedLoggerUsesCurrentDefaultLogger(t *testing.T) {
	roleLog := txlog.NewLogger("role")
	var first, second bytes.Buffer
	defer txlog.SetDefault(nil)

	txlog.SetDefault(slog.New(slog.NewJSONHandler(&first, nil)))
	roleLog.Info("role loaded", "id", int64(1001), "logger", "payload")
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&second, nil)))
	roleLog.ErrorContext(t.Context(), "role save failed", "id", int64(1002), "logger", "payload")

	for _, want := range []struct {
		output     *bytes.Buffer
		level, msg string
		id         int64
	}{
		{&first, "INFO", "role loaded", 1001},
		{&second, "ERROR", "role save failed", 1002},
	} {
		var event map[string]any
		if err := json.Unmarshal(want.output.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		attrs, _ := event["attrs"].(map[string]any)
		if event["level"] != want.level || event["msg"] != want.msg || event["logger"] != "role" ||
			attrs["id"] != float64(want.id) || attrs["logger"] != "payload" {
			t.Fatalf("命名记录器的输出或属性错误 %s", want.output.String())
		}
	}
}

type recordingSlogHandler struct {
	mu      sync.Mutex
	records []slog.Record

	attrs []slog.Attr
	sink  *recordingSlogHandler
}

func (h *recordingSlogHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h *recordingSlogHandler) Handle(_ context.Context, record slog.Record) error {
	sink := h.recordSink()
	sink.mu.Lock()
	defer sink.mu.Unlock()
	clone := record.Clone()
	if len(h.attrs) > 0 {
		clone.AddAttrs(h.attrs...)
	}
	sink.records = append(sink.records, clone)
	return nil
}

func (h *recordingSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	combined := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	combined = append(combined, h.attrs...)
	combined = append(combined, attrs...)
	return &recordingSlogHandler{attrs: combined, sink: h.recordSink()}
}

func (h *recordingSlogHandler) WithGroup(string) slog.Handler {
	return h
}

func (h *recordingSlogHandler) Records() []slog.Record {
	sink := h.recordSink()
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return append([]slog.Record(nil), sink.records...)
}

func (h *recordingSlogHandler) recordSink() *recordingSlogHandler {
	if h.sink != nil {
		return h.sink
	}
	return h
}

func recordHasStringAttr(record slog.Record, key string, value string) bool {
	found := false
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == key && attr.Value.String() == value {
			found = true
			return false
		}
		return true
	})
	return found
}

func recordHasInt64Attr(record slog.Record, key string, value int64) bool {
	found := false
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == key && attr.Value.Int64() == value {
			found = true
			return false
		}
		return true
	})
	return found
}

func recordAttrs(record slog.Record) []slog.Attr {
	attrs := make([]slog.Attr, 0, record.NumAttrs())
	record.Attrs(func(attr slog.Attr) bool {
		attrs = append(attrs, attr)
		return true
	})
	return attrs
}

// 邮箱在构造逐消息的调试属性前检查级别。装配后的快路径应复用同一记录器。
func TestLogDisabledDebugCheck(t *testing.T) {
	var output bytes.Buffer
	txlog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { txlog.SetDefault(nil) })
	ctx := t.Context()
	if n := testing.AllocsPerRun(100, func() {
		if txlog.Default().Enabled(ctx, slog.LevelDebug) {
			t.Fatal("Info 不应启用 Debug")
		}
	}); n != 0 {
		t.Fatalf("关闭 Debug 时每次级别判断分配 %v 次", n)
	}
}
