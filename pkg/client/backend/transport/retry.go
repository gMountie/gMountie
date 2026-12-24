package transport

import (
	"go.uber.org/zap"

	"context"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/client/metrics"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Retry backoff bounds for the windowed retry core. We keep these in code
// (not config) until evidence shows we need to tune them; the wall-clock
// budget is the user-facing knob (rpc.retry_window).
const (
	retryInitialDelay = 100 * time.Millisecond
	retryMaxDelay     = 1 * time.Second
	// retryStallWarnAfter: a retry still running after this long is logged.
	retryStallWarnAfter = 10 * time.Second
)

// isRetryableGrpcError reports whether the given error came back from a gRPC
// call with a status code that indicates a transient failure safe to retry
// for an idempotent operation.
func isRetryableGrpcError(err error) bool {
	if err == nil {
		return false
	}
	s, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch s.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	}
	return false
}

// isAmbiguousGrpcError reports whether a failed attempt may nevertheless have
// been executed by the server (the reply was lost). Aborted ("session not
// found") is the server refusing BEFORE executing anything, so it is not.
func isAmbiguousGrpcError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return false
}

// isUnanswered reports whether err says nothing about the request itself: the
// server was not reached, did not reply, or no longer knows this session. Bytes
// that failed this way are worth sending again.
func isUnanswered(err error) bool {
	return isRetryableGrpcError(err) || status.Code(err) == codes.Canceled || status.Code(err) == codes.Unauthenticated
}

// opClass selects the session-change retry policy for an op.
type opClass int

const (
	classIdempotentRead opClass = iota // GetAttr/Access/*XAttr get/ReadDir/Readlink/StatFs — safe across a new session
	classFdOp                          // Read/Write/Flush/Fsync/Release/Allocate/locks — fd dies on a new session
	classPathMutation                  // Mkdir/Rmdir/Rename/Symlink/Link/Unlink/SetAttr/SetXAttr — replay-unsafe on a new session
)

// retryClient is the slice of the gRPC Client that retryOp depends on.
type retryClient interface {
	SessionID() string
	RetryWindow() time.Duration
	Lifetime() context.Context
	// Metrics returns this client's collector set (or nil when built without
	// metrics). retryOp emits the retry counter through it instead of a
	// package-global dispatcher.
	Metrics() *metrics.Metrics
}

// The real client satisfies retryClient (Tasks 5-7 pass it to retryOp directly).
var _ retryClient = (grpcclient.Client)(nil)

// retryOp runs fn under the transient-retry window. fuseCtx supplies caller
// values; each attempt gets its own perAttempt deadline derived from a
// background base and cancelled when the client lifetime ends (unmount/Close),
// so a spurious FUSE_INTERRUPT can't abort the RPC but unmount can. An
// interactive op (isInteractive) that has run for interruptAfter does honour
// the interrupt and fails with EINTR, so Ctrl-C works while the server is down;
// it also shares its retry window with the ops before it (outage). Transient
// errors (Unavailable/DeadlineExceeded) retry with backoff until the window
// elapses; permanent errors return immediately. On a session-id change
// (Create-fallback recovery), only classIdempotentRead keeps retrying — fd-ops
// and path-mutations stop because their fd is dead / the new idempotency cache
// is empty.
func retryOp[T any](c retryClient, fuseCtx context.Context, op string, class opClass, perAttempt time.Duration, fn func(context.Context) (T, error)) (T, error) {
	return retryTransfer(c, fuseCtx, op, class, perAttempt, nil, fn)
}

// retryTransfer is retryOp for a request that carries file data: see transfer.
func retryTransfer[T any](c retryClient, fuseCtx context.Context, op string, class opClass, perAttempt time.Duration, t *transfer, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	window := c.RetryWindow()
	life := c.Lifetime()
	startID := c.SessionID()
	start := time.Now()
	if t, ok := fuseCtx.Value(startedKey{}).(time.Time); ok {
		start = t
	}
	deadline := start.Add(window)
	backoff := retryInitialDelay
	ambiguous := false // some attempt may have executed server-side
	warned := false    // the "still retrying" warning was logged

	out := &outage{} // private unless the client shares one
	if oc, ok := c.(interface{ outage() *outage }); ok {
		out = oc.outage()
	}

	// base is the parent of every attempt. It is not cancelled by the FUSE op
	// ctx itself (async-preemption fix preserved).
	base, cancelBase := context.WithCancel(context.WithoutCancel(fuseCtx))
	defer cancelBase()
	var interrupted atomic.Bool
	down := false // the server is known not to answer
	interactive := isInteractive(op, class)
	if interactive || fuseCtx.Value(sharedOutageKey{}) != nil {
		deadline, down = out.deadline(start, window), out.ongoing(start, window)
	}
	if interactive || fuseCtx.Value(interruptibleKey{}) != nil {
		// Runs on its own goroutine, and only for an op that is this slow.
		timer := time.AfterFunc(interruptAfter, func() {
			select {
			case <-fuseCtx.Done():
			case <-base.Done():
				return
			}
			// The kernel reports only the first signal, so keep looking.
			for !callerGone(fuseCtx) {
				select {
				case <-time.After(interruptPoll):
				case <-base.Done():
					return
				}
			}
			interrupted.Store(true)
			cancelBase()
		})
		defer timer.Stop()
	}

	for attempt := 0; ; attempt++ {
		// Per-attempt ctx: carries fuseCtx values, own deadline, cancelled by
		// the client lifetime.
		timeout := perAttempt
		if (attempt > 0 || down) && window > 0 {
			// Not the first try, or the server is known to be down: stay near
			// the deadline. With a server that swallows packets a single
			// attempt otherwise takes all of perAttempt.
			timeout = min(perAttempt, max(time.Until(deadline), outageGrace))
		}
		// An op that carries no data to lose stops waiting sooner on a retry.
		attemptCtx, cancel, expired := attemptContext(base, timeout, t, !down && (attempt == 0 || !interactive))
		stop := context.AfterFunc(life, cancel)
		began := time.Now()
		res, err := fn(attemptCtx)
		stop()
		cancel()
		if err != nil && expired() {
			err = status.Error(codes.DeadlineExceeded, "no data for too long")
		}

		if err == nil {
			out.answered()
			if warned {
				log.Log.Info("server answering again; operation recovered",
					zap.String("op", op), zap.Duration("after", time.Since(start).Round(time.Second)))
			}
			return res, nil
		}
		if interrupted.Load() {
			return zero, errFromStatus(proto.FsError_FS_EINTR)
		}
		if !isRetryableGrpcError(err) {
			return zero, err // permanent
		}
		if at, ok := t.progressSince(began); ok {
			// Bytes arrived: the server was there, so this is a new outage.
			out.answered()
			deadline, backoff, down = at.Add(window), retryInitialDelay, false
		}
		if isAmbiguousGrpcError(err) {
			out.failed(time.Now(), window)
		} else {
			out.answered() // "session not found" is an answer
		}
		ambiguous = ambiguous || isAmbiguousGrpcError(err)
		if window <= 0 || life.Err() != nil {
			return zero, err // fail-fast mode, or unmounting
		}
		// Session changed (Create-fallback after a server restart). classFdOp
		// closures run reclaimIfStale on each attempt and reopen their fd, so
		// they keep retrying within the window to self-heal. classPathMutation
		// bails only if an earlier attempt may have EXECUTED (its reply lost):
		// replaying that against the new session's empty idempotency cache
		// could surface a spurious EEXIST/ENOENT. Attempts refused with
		// "session not found" (Aborted) never executed, so retrying them on
		// the new session is safe — the common case right after a restart,
		// which used to fail the op (ENOENT). classIdempotentRead continues.
		replayUnsafe := func() bool {
			return c.SessionID() != startID && class == classPathMutation && ambiguous
		}
		if replayUnsafe() {
			return zero, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if warned {
				log.Log.Warn("server still not answering; giving up (the operation fails with an I/O error)",
					zap.String("op", op), zap.Duration("retried_for", time.Since(start).Round(time.Second)), zap.Error(err))
			}
			return zero, err // window exhausted
		}
		// A long silent stall looked like a hung filesystem: say what is
		// going on once the retry has run for a while.
		if !warned && time.Since(start) >= retryStallWarnAfter {
			warned = true
			log.Log.Warn("server not answering; retrying (the application waits meanwhile)",
				zap.String("op", op), zap.Duration("retry_window", window), zap.Error(err))
		}
		sleep := backoff
		if sleep > remaining {
			sleep = remaining
		}
		select {
		case <-time.After(sleep):
		case <-life.Done():
			return zero, err
		case <-base.Done():
			return zero, errFromStatus(proto.FsError_FS_EINTR)
		}
		if replayUnsafe() {
			return zero, err // the new session came up during the sleep
		}
		if backoff < retryMaxDelay {
			backoff *= 2
			if backoff > retryMaxDelay {
				backoff = retryMaxDelay
			}
		}
		if m := c.Metrics(); m != nil {
			m.RetryInc(op, status.Code(err).String())
		}
	}
}
