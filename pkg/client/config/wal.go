package config

import (
	"time"

	"github.com/spf13/viper"
)

const (
	// DefaultWALEnabled gates the client-side WAL / delegation feature
	// (deferred writes + in-memory overlay + flush + server delegation).
	// Defaults to FALSE: the WAL/delegation machinery is not yet
	// production-stable, so releases default to the proven synchronous
	// write path and WAL is opt-in for testing. When false the client
	// never builds the overlay/coordinator/flusher and never requests
	// delegations (so the server never delegates).
	DefaultWALEnabled = false
	// DefaultWALMaxPendingOps / DefaultWALMaxPendingBytes bound the deferred
	// (not yet flushed) write log; at the cap writes wait for a flush.
	DefaultWALMaxPendingOps   = 10000
	DefaultWALMaxPendingBytes = 64 << 20
	// DefaultWALFlushTimeout bounds a background flush and how long a write
	// waits for room at the cap before failing (EIO).
	DefaultWALFlushTimeout = 60 * time.Second
	// DefaultWALCommitDelay is the WAL group-commit window.
	DefaultWALCommitDelay = 50 * time.Millisecond
)

// WALConfig governs the client-side write-ahead-log / delegation feature.
// WAL rides on the cache (it sits outer of the cache layer); it is only
// active when both the cache and this flag are enabled.
type WALConfig struct {
	// Enabled gates whether the WAL/delegation machinery is built at mount
	// time. Default false: writes go straight through the cache to the
	// transport synchronously and no delegations are requested.
	Enabled bool `mapstructure:"enabled"`
	// MaxPendingOps caps the number of deferred ops not yet flushed to the
	// server (0 = unbounded). At the cap a write waits for a flush.
	MaxPendingOps int `mapstructure:"max_pending_ops" validate:"gte=0"`
	// MaxPendingBytes caps the deferred write payload the same way.
	MaxPendingBytes int64 `mapstructure:"max_pending_bytes" validate:"gte=0"`
	// FlushTimeout bounds a background flush; a write that cannot get room
	// under the caps within it fails with EIO (the server is not draining).
	FlushTimeout time.Duration `mapstructure:"flush_timeout" validate:"gt=0"`
	// CommitDelay is the WAL's group-commit window: deferred ops are written
	// to the local log together (one fsync) at most this long after the first
	// one, and always before an fsync, a flush to the server or an unmount.
	// A client crash can lose up to this much of un-fsynced writes. 0 = one
	// durable commit per op.
	CommitDelay time.Duration `mapstructure:"commit_delay" validate:"gte=0"`
}

// defaultWALConfig returns a WALConfig seeded from the DefaultWAL* constants.
// Single source of the literal defaults, reused by the v==nil fast path and as
// the unmarshal target so it can never drift from the SetDefault block below.
func defaultWALConfig() *WALConfig {
	return &WALConfig{
		Enabled:         DefaultWALEnabled,
		MaxPendingOps:   DefaultWALMaxPendingOps,
		MaxPendingBytes: DefaultWALMaxPendingBytes,
		FlushTimeout:    DefaultWALFlushTimeout,
		CommitDelay:     DefaultWALCommitDelay,
	}
}

// NewWALConfig parses a WALConfig from a viper sub-tree. A nil v yields
// defaults; an empty sub-tree yields defaults; explicit values override.
func NewWALConfig(v *viper.Viper) (*WALConfig, error) {
	cfg := defaultWALConfig()
	if v == nil {
		return cfg, nil
	}
	v.SetDefault("enabled", DefaultWALEnabled)
	v.SetDefault("max_pending_ops", DefaultWALMaxPendingOps)
	v.SetDefault("max_pending_bytes", DefaultWALMaxPendingBytes)
	v.SetDefault("flush_timeout", DefaultWALFlushTimeout)
	v.SetDefault("commit_delay", DefaultWALCommitDelay)
	if err := v.UnmarshalExact(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}
