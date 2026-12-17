// Package log 提供基于 slog 的进程日志入口及命名记录器，不创建或关闭日志输出资源。
// 应用通过 SetDefault 选择输出；未设置时使用 slog.Default，字段和过滤策略由其 Handler 决定。
// 调用方属性统一放入 attrs 组，同组内的键由调用方保证唯一。
package log

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"github.com/ngnl47/tx/internal/logoutput"
	"go.opentelemetry.io/otel/trace"
)

var (
	defaultMu      sync.RWMutex
	defaultHandler *attrsHandler
)

// 预绑定调用属性的分组，保留根 Handler 供命名记录器在组外写入分类。
type attrsHandler struct {
	slog.Handler
	root   slog.Handler
	logger *slog.Logger
}

func bindAttrs(root slog.Handler) *attrsHandler {
	// 允许将 Default() 保存的记录器重新装回，不重复嵌套 attrs。
	if bound, ok := root.(*attrsHandler); ok {
		return bound
	}
	bound := &attrsHandler{Handler: root.WithGroup("attrs"), root: root}
	// 高频路径会先查 Debug 级别，只在切换输出时装配记录器。
	bound.logger = slog.New(bound)
	return bound
}

// SetDefault 替换进程默认记录器，传 nil 时恢复使用 slog.Default。
// 它不关闭旧输出资源；已有 Logger 也会在下一次记录时读取新的默认记录器。
func SetDefault(logger *slog.Logger) {
	var handler *attrsHandler
	if logger != nil {
		handler = bindAttrs(logger.Handler())
	}
	defaultMu.Lock()
	defaultHandler = handler
	defaultMu.Unlock()
}

func configured() *attrsHandler {
	defaultMu.RLock()
	handler := defaultHandler
	defaultMu.RUnlock()
	return handler
}

// BindResource 在装配期为进程日志预绑定顶层资源字段，调用方属性仍在 attrs 内。
// 收尾时仅恢复本次替换的记录器，不覆盖后续 SetDefault 的结果。
func BindResource(attrs ...slog.Attr) func() {
	previous := configured()
	root := slog.Default().Handler()
	if previous != nil {
		root = previous.root
	}
	bound := bindAttrs(root.WithAttrs(attrs))
	var release func()
	if shared, ok := root.(*logoutput.Shared); ok {
		release = shared.Bind(bound.root)
	}
	defaultMu.Lock()
	defaultHandler = bound
	defaultMu.Unlock()
	return func() {
		defaultMu.Lock()
		if release != nil {
			release()
		}
		if defaultHandler == bound {
			defaultHandler = previous
		}
		defaultMu.Unlock()
	}
}

// Default 返回已绑定 attrs 分组的记录器，未设置时使用当前 slog.Default。
func Default() *slog.Logger {
	handler := configured()
	if handler == nil {
		handler = bindAttrs(slog.Default().Handler())
	}
	return handler.logger
}

func Debug(msg string, args ...any) {
	write(context.Background(), "", slog.LevelDebug, msg, args...)
}

func Info(msg string, args ...any) {
	write(context.Background(), "", slog.LevelInfo, msg, args...)
}

func Warn(msg string, args ...any) {
	write(context.Background(), "", slog.LevelWarn, msg, args...)
}

func Error(msg string, args ...any) {
	write(context.Background(), "", slog.LevelError, msg, args...)
}

func DebugContext(ctx context.Context, msg string, args ...any) {
	write(ctx, "", slog.LevelDebug, msg, args...)
}

func InfoContext(ctx context.Context, msg string, args ...any) {
	write(ctx, "", slog.LevelInfo, msg, args...)
}

func WarnContext(ctx context.Context, msg string, args ...any) {
	write(ctx, "", slog.LevelWarn, msg, args...)
}

func ErrorContext(ctx context.Context, msg string, args ...any) {
	write(ctx, "", slog.LevelError, msg, args...)
}

// Logger 只保存日志分类名，不持有独立输出资源。
type Logger struct {
	name string
}

// NewLogger 创建附带 logger 分类字段的轻量记录器，共用进程默认输出。
func NewLogger(name string) Logger {
	return Logger{name: name}
}

func (l Logger) Debug(msg string, args ...any) {
	write(context.Background(), l.name, slog.LevelDebug, msg, args...)
}

func (l Logger) Info(msg string, args ...any) {
	write(context.Background(), l.name, slog.LevelInfo, msg, args...)
}

func (l Logger) Warn(msg string, args ...any) {
	write(context.Background(), l.name, slog.LevelWarn, msg, args...)
}

func (l Logger) Error(msg string, args ...any) {
	write(context.Background(), l.name, slog.LevelError, msg, args...)
}

func (l Logger) DebugContext(ctx context.Context, msg string, args ...any) {
	write(ctx, l.name, slog.LevelDebug, msg, args...)
}

func (l Logger) InfoContext(ctx context.Context, msg string, args ...any) {
	write(ctx, l.name, slog.LevelInfo, msg, args...)
}

func (l Logger) WarnContext(ctx context.Context, msg string, args ...any) {
	write(ctx, l.name, slog.LevelWarn, msg, args...)
}

func (l Logger) ErrorContext(ctx context.Context, msg string, args ...any) {
	write(ctx, l.name, slog.LevelError, msg, args...)
}

func write(ctx context.Context, name string, level slog.Level, msg string, args ...any) {
	if ctx == nil {
		ctx = context.Background()
	}
	bound := configured()
	grouped := bound != nil && name == ""
	var handler slog.Handler
	if grouped {
		handler = bound.Handler
	} else if bound != nil {
		handler = bound.root
	} else {
		handler = slog.Default().Handler()
	}
	if !handler.Enabled(ctx, level) {
		return
	}
	var pcs [1]uintptr
	runtime.Callers(3, pcs[:])
	record := slog.NewRecord(time.Now(), level, msg, pcs[0])
	// 先过滤级别，只读取调用方已有的上下文，不创建 Span 或重新采样。
	if level >= slog.LevelWarn {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			if grouped {
				handler = bound.root
				grouped = false
			}
			record.AddAttrs(slog.String("trace_id", sc.TraceID().String()),
				slog.String("span_id", sc.SpanID().String()), slog.Bool("trace_sampled", sc.IsSampled()))
		}
	}
	if name != "" {
		record.AddAttrs(slog.String("logger", name))
	}
	// 未装配时跟随 slog.Default 变化，命名日志需将 logger 留在组外。
	if grouped {
		record.Add(args...)
	} else if len(args) > 0 {
		record.AddAttrs(slog.Group("attrs", args...))
	}
	_ = handler.Handle(ctx, record)
}
