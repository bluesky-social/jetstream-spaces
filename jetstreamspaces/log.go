package jetstreamspaces

import (
	"context"
	"errors"
	"io"
	"log/slog"
)

// sourceLogger is nil-safe so tests and embedders can construct a Manager
// literal without touching logging.
type sourceLogger struct{ logger *slog.Logger }

func (l sourceLogger) Debug(msg string, args ...any) {
	if l.logger != nil {
		l.logger.Debug(msg, args...)
	}
}

func (l sourceLogger) Info(msg string, args ...any) {
	if l.logger != nil {
		l.logger.Info(msg, args...)
	}
}

func (l sourceLogger) Warn(msg string, args ...any) {
	if l.logger != nil {
		l.logger.Warn(msg, args...)
	}
}

func (l sourceLogger) Error(msg string, args ...any) {
	if l.logger != nil {
		l.logger.Error(msg, args...)
	}
}

func (l sourceLogger) Log(ctx context.Context, level slog.Level, msg string, args ...any) {
	if l.logger != nil {
		l.logger.Log(ctx, level, msg, args...)
	}
}

// initLogging creates the default JSON logger when the embedder did not supply
// one. The default level is Info: per-repo and per-notification detail is
// logged at Debug so production stays quiet.
func (m *Manager) initLogging() {
	if m.opts.Logger != nil {
		m.log.logger = m.opts.Logger.With("component", "jetstreamspaces")
		return
	}
	if m.opts.Diagnostics == nil || m.opts.Diagnostics == io.Discard {
		m.log.logger = slog.New(slog.DiscardHandler)
		return
	}
	m.log.logger = slog.New(slog.NewJSONHandler(m.opts.Diagnostics, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

func (m *Manager) logPhaseChange(from, to string) {
	if from == to {
		return
	}
	m.log.Info("source phase changed", "from", from, "to", to)
}

func (m *Manager) logPhaseResult(phase string, err error) {
	switch {
	case err == nil:
		m.log.Info(phase + " complete")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		m.log.Debug(phase + " interrupted")
	default:
		m.log.Error(phase+" failed", "err", err)
	}
}
