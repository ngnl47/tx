package framework

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	duelog "github.com/dobyte/due/v2/log"
	"github.com/ngnl47/tx/internal/logoutput"
)

var (
	installDueLogger sync.Once
	dueOutput        atomic.Pointer[logoutput.Shared]
)

// Due 的全局记录器只在首次启动、组件工作前安装。旧连接可能仍在写日志，
// 后续启动仅切换共享出口，实例绑定和释放仍由各轮自己的 Shared 管理。
func configureDueLogger(handler *logoutput.Shared) {
	dueOutput.Store(handler)
	installDueLogger.Do(func() {
		sink := dueLogSink{}
		duelog.SetLogger(&dueLogger{duelog.NewLogger(
			duelog.WithTerminals(duelog.Terminal(sink.Name())),
			duelog.WithSyncers(sink),
			// 原生阈值在构造时固定，实际级别由本轮 Handler 决定。
			duelog.WithLevel(duelog.LevelDebug),
			duelog.WithCallFullPath(true),
			// Due 的 gRPC 恢复器以 Error 上报 panic，保留原生堆栈。
			duelog.WithStackLevel(duelog.LevelError),
		)})
	})
}

type dueLogger struct {
	duelog.Logger
}

// Gate 在构造逐消息调试日志前查询此级别。
func (*dueLogger) Enabled(ctx context.Context, level slog.Level) bool {
	return dueOutput.Load().Current().Enabled(ctx, level)
}

type dueLogSink struct{}

func (dueLogSink) Name() string { return "tx" }

// Container 关闭 Due 时，进程仍需输出排水结果。输出资源归宿主所有。
func (dueLogSink) Close() error { return nil }

func (dueLogSink) Write(e *duelog.Entity) error {
	level := slog.LevelError
	switch e.Level {
	case duelog.LevelDebug:
		level = slog.LevelDebug
	case duelog.LevelInfo:
		level = slog.LevelInfo
	case duelog.LevelWarn:
		level = slog.LevelWarn
	}
	// Due 直接调用日志方法时不经过 Enabled。过滤和写入必须使用同一份出口。
	ctx := context.Background()
	handler := dueOutput.Load().Current()
	if !handler.Enabled(ctx, level) {
		return nil
	}
	// Due 已解析调用位置，不能从当前调用栈重新推断业务位置。
	record := slog.NewRecord(e.Now, level, e.Message, 0)
	record.AddAttrs(slog.String("logger", "due"), slog.String(slog.SourceKey, shortLogPath(e.Caller)))
	var attrs []slog.Attr
	if e.Level == duelog.LevelPanic || e.Level == duelog.LevelFatal {
		attrs = append(attrs, slog.String("kind", string(e.Level)))
	}
	if len(e.Frames) > 0 {
		frames := make([]string, 0, len(e.Frames))
		for _, frame := range e.Frames {
			frames = append(frames, frame.Function+" "+formatLogSource(frame.File, frame.Line))
		}
		attrs = append(attrs, slog.Any("stack", frames))
	}
	if len(attrs) > 0 {
		record.AddAttrs(slog.GroupAttrs("attrs", attrs...))
	}
	return handler.Handle(ctx, record)
}
