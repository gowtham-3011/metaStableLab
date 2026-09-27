// Package logx configures structured JSON logging for every service.
package logx

import (
	"log/slog"
	"os"
	"strings"
)

// New returns a JSON logger tagged with the service name. Structured logs
// are machine-parseable, so a run's logs can be joined with its metrics.
// LOG_LEVEL=debug enables per-request logging (noisy; off by default).
func New(service string) *slog.Logger {
	level := slog.LevelInfo
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		level = slog.LevelDebug
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	return slog.New(h).With("service", service)
}
