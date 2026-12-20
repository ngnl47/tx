package framework

import (
	"fmt"
	"log/slog"
	"os"
	"strings"

	txlog "github.com/ngnl47/tx/log"
)

func configureLogger(config LogConfig) error {
	output := config.Output
	if output == nil {
		output = os.Stdout
	}
	level, err := parseLogLevel(config.Level)
	if err != nil {
		return err
	}
	var handler slog.Handler
	switch strings.ToLower(strings.TrimSpace(config.Format)) {
	case "", "console":
		handler = newConsoleHandler(output, level)
	case "json":
		handler = slog.NewJSONHandler(output, &slog.HandlerOptions{
			AddSource:   true,
			Level:       level,
			ReplaceAttr: replaceJSONLogAttr,
		})
	default:
		return fmt.Errorf("framework: unknown log format %q", config.Format)
	}
	txlog.SetDefault(slog.New(handler))
	return nil
}

func parseLogLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("framework: unknown log level %q", value)
	}
}
