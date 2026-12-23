package transport

import (
	"context"
	"sync"
	"time"

	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
)

const (
	// interruptAfter: a signal to the calling process ends an op only once the
	// op has run this long. Earlier interrupts are ignored, since they are
	// mostly spurious (the Go runtime preempts threads with signals).
	interruptAfter = 2 * time.Second
	// interruptPoll is how often a waiting op looks again.
	interruptPoll = 200 * time.Millisecond
	// outageGrace is how long an op may still retry when the server has already
	// been unreachable for a whole retry window. Longer than the client's
	// reconnect backoff, so an op started when the server is back succeeds.
	outageGrace = 3 * time.Second
)

// interactiveOps are the fd ops an application waits for and that lose nothing
// when given up: unlike a write, flush or fsync, they carry no data. Reads of
// metadata and path mutations are interactive by class.
var interactiveOps = map[string]bool{
	"Open": true, "Read": true, "GetLk": true, "FGetAttr": true, "Lseek": true,
}

func isInteractive(op string, class opClass) bool {
	if class == classFdOp {
		return interactiveOps[op]
	}
	return op != "FsyncPath"
}

// outage remembers since when the server has not answered, across ops. Without
// it every op of a command (lookup, open, stat, ...) waited a full retry window
// of its own, so one `ls` on a dead server hung for minutes.
type outage struct {
	mu          sync.Mutex
	first, last time.Time
}

// failed records a transient failure. A failure long after the previous one
// starts a new outage: nothing says the server was down in between.
func (o *outage) failed(now time.Time, window time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.first.IsZero() || now.Sub(o.last) > window {
		o.first = now
	}
	o.last = now
}

// answered ends the outage.
func (o *outage) answered() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.first, o.last = time.Time{}, time.Time{}
}

// deadline is when an interactive op started at start must give up.
func (o *outage) deadline(start time.Time, window time.Duration) time.Time {
	full := start.Add(window)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.first.IsZero() || start.Sub(o.last) > window {
		return full
	}
	shared := o.first.Add(window)
	if grace := start.Add(min(outageGrace, window)); shared.Before(grace) {
		return grace
	}
	return shared
}

// ongoing reports whether the server is known not to answer when an op starts.
func (o *outage) ongoing(start time.Time, window time.Duration) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return !o.first.IsZero() && start.Sub(o.last) <= window
}

// over reports whether an outage is on and an op started at start has used up
// its share of the window.
func (o *outage) over(now, start time.Time, window time.Duration) bool {
	o.mu.Lock()
	ongoing := !o.first.IsZero()
	o.mu.Unlock()
	return ongoing && now.After(o.deadline(start, window))
}

type sharedOutageKey struct{}

// withSharedOutage marks a write whose bytes are kept when it fails: it shares
// the retry window with the ops before it, like an interactive op.
func withSharedOutage(ctx context.Context) context.Context {
	return context.WithValue(ctx, sharedOutageKey{}, true)
}

// outageClient is a gRPC client with the outage state its ops share.
type outageClient struct {
	grpcclient.Client
	out outage
}

func (c *outageClient) outage() *outage { return &c.out }
