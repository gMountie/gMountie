package grpc

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"go.uber.org/zap"
)

const (
	recoveryInitialBackoff     = 200 * time.Millisecond
	recoveryMaxBackoff         = 2 * time.Second
	defaultReattachCallTimeout = 5 * time.Second
	recoveryLogInterval        = 10 * time.Minute
)

// SessionHandshake owns the client-side lifecycle of a server session: it
// calls Create on connect, runs a goroutine that drains the Keepalive
// stream, and — when the stream breaks — reattaches via Resume (or falls
// back to a fresh Create) and reopens the stream. The loop exits only
// when Close cancels the long-lived stream context. Establish is not
// safe under concurrent calls; the expected usage is one Establish on
// connect, then one Close at teardown.
type SessionHandshake struct {
	client    proto.SessionServiceClient
	sessionID string
	problem   error // last recovery failure; guarded by mu
	bootEpoch string
	running   atomic.Bool
	// healthy is true exactly while a keepalive stream is currently open
	// and draining. It goes false initially, during recovery, and after
	// teardown. It is safe to read from any goroutine (atomic).
	healthy atomic.Bool

	streamCtx    context.Context
	streamCancel context.CancelFunc
	done         chan struct{}

	// callTimeout bounds the unary Resume and Create RPCs inside tryReattach.
	// The Keepalive stream itself is still opened on the long-lived streamCtx
	// so a timeout firing does not tear down an otherwise-healthy stream.
	callTimeout time.Duration

	// volume is the volume name sent in SessionResumeRequest so the server can
	// return the correct per-(identity, volume) seq-watermark. Set via
	// SetVolume before the first reconnect can fire.
	volume string

	// resumeWatermark holds the last watermark returned by a successful Resume
	// reply. Exposed via ResumeWatermark() so the mount can seed coord.Replay.
	resumeWatermark uint64

	mu sync.Mutex
}

func NewSessionHandshake(client proto.SessionServiceClient) *SessionHandshake {
	return &SessionHandshake{
		client:      client,
		callTimeout: defaultReattachCallTimeout,
	}
}

// SetVolume records the volume name to include in SessionResumeRequest. It must
// be called before Establish (or at least before the first reconnect fires).
func (h *SessionHandshake) SetVolume(volume string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.volume = volume
}

// ResumeWatermark returns the server's seq-watermark from the most recent
// successful Resume reply. Zero means no Resume has succeeded yet.
func (h *SessionHandshake) ResumeWatermark() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.resumeWatermark
}

func (h *SessionHandshake) setResumeWatermark(wm uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resumeWatermark = wm
}

func (h *SessionHandshake) SessionID() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sessionID
}

func (h *SessionHandshake) BootEpoch() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.bootEpoch
}

func (h *SessionHandshake) isRunning() bool {
	return h.running.Load()
}

// IsHealthy reports whether a keepalive stream is currently open and draining.
// It is true only after Establish succeeds and until the stream breaks (at which
// point it goes false for the duration of recovery) or Close is called.
func (h *SessionHandshake) IsHealthy() bool {
	return h.healthy.Load()
}

// Problem is why the session is down: the error of the last recovery attempt,
// nil while the session is healthy.
func (h *SessionHandshake) Problem() error {
	if h.healthy.Load() {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.problem
}

func (h *SessionHandshake) setProblem(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.problem = err
}

func (h *SessionHandshake) setSessionID(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sessionID = id
}

// setSession changes both at once: whoever reads the same session id before and
// after the boot epoch has the epoch of that session.
func (h *SessionHandshake) setSession(id, bootEpoch string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sessionID, h.bootEpoch = id, bootEpoch
}

// Establish calls Create and opens the initial Keepalive stream, then
// launches the background recovery loop.
func (h *SessionHandshake) Establish(ctx context.Context) error {
	h.mu.Lock()
	if h.sessionID != "" {
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()

	reply, err := h.client.Create(ctx, &proto.SessionCreateRequest{})
	if err != nil {
		return errors.Wrap(err, "session create")
	}
	h.setSession(reply.SessionId, reply.BootEpoch)

	streamCtx, cancel := context.WithCancel(context.Background())
	// Open the initial Keepalive on the long-lived streamCtx. A streaming
	// RPC's stream lives for the life of the context it was opened with, so
	// opening it on a short-lived/bounded context and cancelling that would
	// tear the stream down the instant Establish returned — forcing a
	// spurious recover() and a misleading "keepalive stream errored" warning
	// on every connect. The open itself doesn't block (gRPC returns the
	// stream before the first Recv), and the unary Create above is already
	// bounded by ctx, so Connect can't hang here.
	stream, err := h.client.Keepalive(streamCtx, &proto.KeepaliveRequest{SessionId: reply.SessionId})
	if err != nil {
		cancel()
		h.setSessionID("")
		return errors.Wrap(err, "session keepalive open")
	}

	h.streamCtx = streamCtx
	h.streamCancel = cancel
	h.done = make(chan struct{})
	h.running.Store(true)
	h.healthy.Store(true)
	go h.keepaliveLoop(stream)
	return nil
}

// keepaliveLoop drains the current stream, and on any non-EOF error tries
// to re-establish the session (Resume → Create fallback). Exits only when
// h.streamCtx is cancelled.
func (h *SessionHandshake) keepaliveLoop(initial proto.SessionService_KeepaliveClient) {
	defer func() {
		h.running.Store(false)
		h.healthy.Store(false)
		close(h.done)
	}()

	stream := initial
	for {
		// Drain the current stream until error.
		for {
			if _, err := stream.Recv(); err != nil {
				if h.streamCtx.Err() != nil {
					return
				}
				if errors.Is(err, io.EOF) {
					log.Log.Info("keepalive stream closed by server; recovering",
						zap.String("session_fp", common.FingerprintID(h.SessionID())))
				} else {
					log.Log.Warn("keepalive stream errored; recovering",
						zap.String("session_fp", common.FingerprintID(h.SessionID())),
						zap.Error(err))
				}
				// Mark unhealthy before recovery so that basic-auth is
				// re-sent on Create/Resume during the reattach window.
				h.healthy.Store(false)
				break
			}
		}

		newStream, err := h.recover()
		if err != nil {
			// recover() only returns an error when streamCtx is cancelled.
			return
		}
		// Recovery succeeded; the new keepalive stream is open.
		h.healthy.Store(true)
		stream = newStream
	}
}

// recover attempts to reattach via Resume, falling back to Create, with
// capped exponential backoff. Returns the new Keepalive stream on success,
// or an error if h.streamCtx is cancelled.
func (h *SessionHandshake) recover() (proto.SessionService_KeepaliveClient, error) {
	backoff := recoveryInitialBackoff
	var lastLogged string
	var loggedAt time.Time
	for {
		if h.streamCtx.Err() != nil {
			return nil, h.streamCtx.Err()
		}

		stream, err := h.tryReattach()
		h.setProblem(err)
		if err == nil {
			return stream, nil
		}
		// If Close cancelled streamCtx while we were reattaching, this
		// failure is just teardown — exit quietly instead of logging a
		// recovery warning and backing off.
		if h.streamCtx.Err() != nil {
			return nil, h.streamCtx.Err()
		}
		// A server can be away for days: repeat the same problem only rarely.
		if msg := err.Error(); msg != lastLogged || time.Since(loggedAt) >= recoveryLogInterval {
			lastLogged, loggedAt = msg, time.Now()
			log.Log.Warn("no session with the server; trying again until it answers", zap.Error(err))
		}

		t := time.NewTimer(backoff)
		select {
		case <-h.streamCtx.Done():
			t.Stop()
			return nil, h.streamCtx.Err()
		case <-t.C:
		}
		t.Stop()
		if backoff < recoveryMaxBackoff {
			backoff *= 2
			if backoff > recoveryMaxBackoff {
				backoff = recoveryMaxBackoff
			}
		}
	}
}

// tryReattach makes ONE attempt at session recovery: Resume first, then a
// fresh Create if Resume returns Resumed=false. Returns the new Keepalive
// stream on success.
//
// The unary Resume and Create calls share a single callTimeout-derived
// context — one reattach attempt never exceeds callTimeout in total, so a
// TCP-reachable-but-unresponsive server (e.g. mid rolling-restart) cannot
// stall the recovery loop indefinitely while pending FS ops burn their
// retry budget. A Create after a slow Resumed=false therefore runs on the
// budget's remainder; do not split this into two per-call timeouts. The Keepalive stream is deliberately opened on h.streamCtx —
// not the bounded callCtx — so the stream survives past the per-call deadline.
func (h *SessionHandshake) tryReattach() (proto.SessionService_KeepaliveClient, error) {
	callCtx, cancel := context.WithTimeout(h.streamCtx, h.callTimeout)
	defer cancel()

	currentID := h.SessionID()
	if currentID != "" {
		h.mu.Lock()
		vol := h.volume
		h.mu.Unlock()
		resp, err := h.client.Resume(callCtx, &proto.SessionResumeRequest{
			SessionId: currentID,
			Volume:    vol,
		})
		if err != nil {
			return nil, errors.Wrap(err, "resume")
		}
		if resp.Resumed {
			// Store the server's seq-watermark so the coordinator can seed
			// Replay with the correct starting point (ops ≤ watermark already
			// committed, no need to re-send them).
			h.setResumeWatermark(resp.GetWatermark())
			log.Log.Info("session resumed",
				zap.String("session_fp", common.FingerprintID(currentID)),
				zap.Uint64("resume_watermark", resp.GetWatermark()))
			// Keepalive must use the long-lived streamCtx, not callCtx — a bounded
			// ctx would tear the stream down when the timeout fires.
			return h.client.Keepalive(h.streamCtx, &proto.KeepaliveRequest{SessionId: currentID})
		}
	}
	// Resume said no — fall back to a fresh Create.
	resp, err := h.client.Create(callCtx, &proto.SessionCreateRequest{})
	if err != nil {
		return nil, errors.Wrap(err, "create after resume failure")
	}
	h.setSession(resp.SessionId, resp.BootEpoch)
	log.Log.Info("session re-created after resume failure (open fds are now invalid)",
		zap.String("old_session_fp", common.FingerprintID(currentID)),
		zap.String("new_session_fp", common.FingerprintID(resp.SessionId)))
	// Same as above: Keepalive on streamCtx so the stream outlives the call budget.
	return h.client.Keepalive(h.streamCtx, &proto.KeepaliveRequest{SessionId: resp.SessionId})
}

// Close cancels the long-lived stream context and waits for the recovery
// loop to exit. Safe to call when Establish was never called or failed.
func (h *SessionHandshake) Close() error {
	if h.streamCancel != nil {
		h.streamCancel()
	}
	if h.done != nil {
		<-h.done
	}
	return nil
}
