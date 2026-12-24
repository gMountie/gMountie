package transport

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	// minLinkRate is the slowest line, in bytes per second, on which data still
	// gets through: a data request may take as long as the bytes under way need
	// at this rate, on top of rpc.timeout_io.
	minLinkRate = 32 << 10
	// readFrameAllowance stands for the bytes of a read that have to arrive
	// before the client sees any of them: one frame of the server.
	readFrameAllowance = 1 << 20
)

// linkLoad counts the bytes this mount has under way in one direction. All its
// data requests share the line, so each has to wait for the others too.
type linkLoad struct{ bytes atomic.Int64 }

// begin adds n bytes until the returned func is called.
func (l *linkLoad) begin(n int) (end func()) {
	l.bytes.Add(int64(n))
	return func() { l.bytes.Add(int64(-n)) }
}

// extra is the time the bytes under way may take.
func (l *linkLoad) extra() time.Duration {
	return time.Duration(l.bytes.Load()) * time.Second / minLinkRate
}

// transfer tells a slow data request from one that is not answered. The time
// limit of an attempt then counts from the last bytes that arrived, and grows
// with what is under way; a retry window starts again with every progress.
type transfer struct {
	load *linkLoad
	last atomic.Int64 // when bytes last arrived (UnixNano); 0 = not yet
}

// progress records that bytes arrived.
func (t *transfer) progress() { t.last.Store(time.Now().UnixNano()) }

// progressSince returns when bytes last arrived, if that was after start.
func (t *transfer) progressSince(start time.Time) (time.Time, bool) {
	if t == nil {
		return time.Time{}, false
	}
	at := time.Unix(0, t.last.Load())
	return at, at.After(start)
}

// attemptContext bounds one attempt. Without a transfer that is a plain
// deadline. With one, expired reports whether the attempt ran out of time: gRPC
// then calls it cancelled.
//
// patient: the server is not known to be down, so wait for the bytes under way
// before the first answer too.
func attemptContext(base context.Context, limit time.Duration, t *transfer, patient bool) (ctx context.Context, cancel context.CancelFunc, expired func() bool) {
	if t == nil {
		ctx, cancel = context.WithTimeout(base, limit)
		return ctx, cancel, func() bool { return false }
	}
	ctx, cancelCtx := context.WithCancel(base)
	var out atomic.Bool
	start := time.Now()
	go func() {
		timer := time.NewTimer(limit)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			since, moving := t.progressSince(start)
			if !moving {
				since = start
			}
			allowed := limit
			if patient || moving {
				allowed += t.load.extra()
			}
			left := allowed - time.Since(since)
			if left <= 0 {
				out.Store(true)
				cancelCtx()
				return
			}
			timer.Reset(left)
		}
	}()
	return ctx, cancelCtx, out.Load
}
