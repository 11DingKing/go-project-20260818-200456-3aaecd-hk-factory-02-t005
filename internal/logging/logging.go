package logging

import (
	"context"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
)

// Logger is the structured logging contract used across the service layer. It
// keeps business code decoupled from the zerolog implementation so tests can
// inject a no-op logger.
type Logger interface {
	Info(ctx context.Context, msg string, kv ...any)
	Warn(ctx context.Context, msg string, kv ...any)
	Error(ctx context.Context, msg string, kv ...any)
	Debug(ctx context.Context, msg string, kv ...any)
}

// LoggerLike is an alias retained for readability at construction sites.
type LoggerLike = Logger

type zerologLogger struct {
	log zerolog.Logger
}

// New returns a Logger writing JSON to out. Level controls verbosity.
func New(out io.Writer, level string) Logger {
	zerolog.TimeFieldFormat = time.RFC3339Nano
	lvl, err := zerolog.ParseLevel(level)
	if err != nil || lvl == zerolog.NoLevel {
		lvl = zerolog.InfoLevel
	}
	l := zerolog.New(out).Level(lvl).With().Timestamp().Str("service", "eqms").Logger()
	return &zerologLogger{log: l}
}

// Default returns a logger writing to stderr at info level.
func Default() Logger { return New(os.Stderr, "info") }

// Nop returns a logger that discards everything; useful in tests.
func Nop() Logger { return &zerologLogger{log: zerolog.Nop()} }

func (z *zerologLogger) event(ctx context.Context, lvl zerolog.Level, msg string, kv []any) *zerolog.Event {
	e := z.log.WithLevel(lvl).Ctx(ctx)
	for i := 0; i+1 < len(kv); i += 2 {
		key, ok := kv[i].(string)
		if !ok {
			continue
		}
		e = e.Interface(key, kv[i+1])
	}
	return e
}

func (z *zerologLogger) Info(ctx context.Context, msg string, kv ...any) {
	z.event(ctx, zerolog.InfoLevel, msg, kv).Msg(msg)
}
func (z *zerologLogger) Warn(ctx context.Context, msg string, kv ...any) {
	z.event(ctx, zerolog.WarnLevel, msg, kv).Msg(msg)
}
func (z *zerologLogger) Error(ctx context.Context, msg string, kv ...any) {
	z.event(ctx, zerolog.ErrorLevel, msg, kv).Msg(msg)
}
func (z *zerologLogger) Debug(ctx context.Context, msg string, kv ...any) {
	z.event(ctx, zerolog.DebugLevel, msg, kv).Msg(msg)
}
