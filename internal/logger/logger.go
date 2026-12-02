package logger

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/natefinch/lumberjack.v2"

	"tp-job/internal/config"
)

// Init 初始化全局日志：同时输出到控制台和滚动文件。
func Init(cfg config.Log) (*slog.Logger, error) {
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("创建日志目录失败: %w", err)
	}

	lumber := &lumberjack.Logger{
		Filename:   filepath.Join(cfg.Dir, cfg.FileName),
		MaxSize:    cfg.MaxSizeMB,
		MaxBackups: cfg.MaxBackups,
		MaxAge:     cfg.MaxAgeDays,
		Compress:   true,
	}

	// 控制台 + 文件双写
	multi := io.MultiWriter(os.Stdout, lumber)

	level := parseLevel(cfg.Level)
	handler := slog.NewJSONHandler(multi, &slog.HandlerOptions{
		Level:     level,
		AddSource: false,
	})
	l := slog.New(handler).With("service", "tp-job")
	slog.SetDefault(l)
	return l, nil
}

// L 返回全局 logger(经 slog.Default 并发安全读取)
func L() *slog.Logger {
	return slog.Default()
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
