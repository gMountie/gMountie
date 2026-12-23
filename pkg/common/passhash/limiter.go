package passhash

import (
	"context"
	"errors"
	"runtime"
	"time"
)

// ErrBusy means that no verification slot came free in time. It says nothing
// about the password.
var ErrBusy = errors.New("password verification is busy")

// queueWait is how long a verification waits for a free slot.
const queueWait = 5 * time.Second

// Limiter bounds how many verifications run at once. Each takes 64 MiB and
// several cores, for callers who have not logged in yet: a flood of attempts
// must not take the whole machine. Its capacity is the number of slots.
type Limiter chan struct{}

// NewLimiter has half as many slots as there are usable CPUs (a verification is
// itself multi-threaded), at least 2 and at most 8 (512 MiB).
func NewLimiter() Limiter {
	return make(Limiter, min(max(runtime.GOMAXPROCS(0)/2, 2), 8))
}

// Verify is the package's Verify inside a slot. Without one it returns ErrBusy,
// or ctx's error.
func (l Limiter) Verify(ctx context.Context, hash, password string) (bool, error) {
	timer := time.NewTimer(queueWait)
	defer timer.Stop()
	select {
	case l <- struct{}{}:
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return false, ErrBusy
	}
	defer func() { <-l }()
	return Verify(hash, password)
}
