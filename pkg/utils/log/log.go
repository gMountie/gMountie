// Package log owns the project logger (Log, a named *zap.Logger).
//
// IMPORTANT — importable-library contract: importing this package has no
// process-global side effects. The package logger is built lazily at init
// (stderr, auto-detected encoder) but zap's globals and the stdlib `log`
// default logger are NOT touched unless the host binary explicitly opts in
// via HijackGlobals. The gmountie CLI opts in (cmd/commands.Execute); a
// third-party program importing pkg/client or pkg/server keeps its own
// logging configuration.
package log

import (
	"io"
	"log"
	"os"
	"slices"
	"sync/atomic"

	"github.com/pkg/errors"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/term"
)

// LogConfig controls runtime logger behaviour. Both fields are optional;
// zero values trigger auto-detect / defaults.
type LogConfig struct {
	// Format selects the encoder. "console" (human-friendly), "json"
	// (machine-friendly), or "" to auto-detect: console if stderr is a
	// TTY, json otherwise.
	Format string `mapstructure:"format"`
	// Level is "debug" | "info" | "warn" | "error". Empty -> info.
	Level string `mapstructure:"level"`
}

// Log is the project logger. Reconfigure changes what it does and not the
// variable, so it is safe while other goroutines log.
var Log = zap.New(&current, zap.AddCaller()).Named("gMountie")

// current is the core behind Log.
var current swapCore

// swapCore passes everything to a core that can be replaced at any time.
type swapCore struct{ core atomic.Pointer[zapcore.Core] }

func (c *swapCore) set(core zapcore.Core) { c.core.Store(&core) }

func (c *swapCore) get() zapcore.Core {
	if core := c.core.Load(); core != nil {
		return *core
	}
	return zapcore.NewNopCore()
}

func (c *swapCore) Enabled(l zapcore.Level) bool { return c.get().Enabled(l) }

// With binds to the present core: such a logger keeps its settings.
func (c *swapCore) With(fields []zapcore.Field) zapcore.Core { return c.get().With(fields) }

func (c *swapCore) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return c.get().Check(e, ce)
}
func (c *swapCore) Write(e zapcore.Entry, fields []zapcore.Field) error {
	return c.get().Write(e, fields)
}
func (c *swapCore) Sync() error { return c.get().Sync() }

// plainErrors logs an error as its message. By itself zap adds the stack trace
// that pkg/errors keeps, which only helps when debugging.
type plainErrors struct{ zapcore.Core }

func (c plainErrors) With(fields []zapcore.Field) zapcore.Core {
	return plainErrors{c.Core.With(withoutStacks(fields))}
}

func (c plainErrors) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(e.Level) {
		return ce.AddCore(e, c)
	}
	return ce
}

func (c plainErrors) Write(e zapcore.Entry, fields []zapcore.Field) error {
	return c.Core.Write(e, withoutStacks(fields))
}

// message has an error's text and hides its other methods from zap.
type message struct{ err error }

func (m message) Error() string { return m.err.Error() }

func withoutStacks(fields []zapcore.Field) []zapcore.Field {
	out := slices.Clone(fields)
	for i, f := range out {
		if err, ok := f.Interface.(error); ok && f.Type == zapcore.ErrorType {
			out[i].Interface = message{err}
		}
	}
	return out
}

// globalsHijacked records the HijackGlobals opt-in so subsequent Reconfigure
// calls keep the process globals pointing at the rebuilt logger.
var globalsHijacked bool

func init() {
	_ = Reconfigure(LogConfig{}, os.Stderr) // cannot fail with an empty config
}

// chooseFormat resolves the encoder name from config + TTY state.
func chooseFormat(configured string, isTTY bool) string {
	if configured != "" {
		return configured
	}
	if isTTY {
		return "console"
	}
	return "json"
}

func parseLevel(s string) (zapcore.Level, error) {
	if s == "" {
		return zapcore.InfoLevel, nil
	}
	var lvl zapcore.Level
	if err := lvl.UnmarshalText([]byte(s)); err != nil {
		return 0, errors.Wrapf(err, "parse log level %q", s)
	}
	return lvl, nil
}

// Reconfigure rebuilds the package logger from cfg. `sink` is where
// output goes; in production callers pass os.Stderr. Tests can pass
// a *bytes.Buffer.
//
// Reconfigure only changes the package-level Log. Process globals (zap's
// global loggers, the stdlib `log` output) are left alone unless the binary
// previously opted in via HijackGlobals, in which case they are re-pointed
// at the new logger so the opt-in stays in effect across reconfigurations.
func Reconfigure(cfg LogConfig, sink io.Writer) error {
	lvl, err := parseLevel(cfg.Level)
	if err != nil {
		return err
	}
	isTTY := false
	if f, ok := sink.(*os.File); ok {
		isTTY = term.IsTerminal(int(f.Fd()))
	}
	format := chooseFormat(cfg.Format, isTTY)

	var enc zapcore.Encoder
	if format == "console" {
		encCfg := zap.NewDevelopmentEncoderConfig()
		enc = zapcore.NewConsoleEncoder(encCfg)
	} else {
		encCfg := zap.NewProductionEncoderConfig()
		encCfg.TimeKey = "ts"
		encCfg.MessageKey = "msg"
		encCfg.EncodeTime = zapcore.ISO8601TimeEncoder
		enc = zapcore.NewJSONEncoder(encCfg)
	}
	core := zapcore.NewCore(enc, zapcore.AddSync(sink), lvl)
	if lvl > zapcore.DebugLevel {
		core = plainErrors{core}
	}
	current.set(core)

	if globalsHijacked {
		return applyGlobalHijack()
	}
	return nil
}

// HijackGlobals routes process-global logging through the package logger:
// zap.ReplaceGlobals plus redirecting the stdlib `log` default logger (which
// third-party code such as go-fuse writes to) into Log. This is the explicit
// opt-in for binaries that own the process (the gmountie CLI calls it once
// from cmd/commands.Execute); it must never run as an import side effect, so
// library consumers of pkg/... keep their own global loggers. The opt-in is
// sticky: later Reconfigure calls re-apply it to the rebuilt logger.
func HijackGlobals() error {
	globalsHijacked = true
	return applyGlobalHijack()
}

// applyGlobalHijack points zap's globals and the stdlib default logger at
// the current package logger.
func applyGlobalHijack() error {
	zap.ReplaceGlobals(Log)
	stdLogger, err := zap.NewStdLogAt(Log.Named("std"), zapcore.DebugLevel)
	if err != nil {
		return errors.Wrap(err, "wire stdlib log")
	}
	log.Default().SetOutput(stdLogger.Writer())
	return nil
}
