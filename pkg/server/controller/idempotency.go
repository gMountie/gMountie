package controller

import (
	"context"
	"errors"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/server/service"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// resolveSession looks up a session by id and enforces ownership.
// Empty id → InvalidArgument; unknown id → Aborted ("session not found"): the
// request was NOT executed, so a client retries it once its session is
// re-established (after a server restart or a reap) — distinct from NotFound,
// which means a path is gone.
// When the session was created with a non-empty principal, the caller's
// principal (from ctx) must match — otherwise PermissionDenied is returned.
// This check is a no-op for sessions created without an auth layer (empty
// principal) and for basic-auth (the interceptor sets ctx principal = session
// principal, so they are equal by construction). It binds only mTLS callers
// to their own sessions, preventing cert-CN=bob from using alice's session_id.
func resolveSession(ctx context.Context, sessions service.SessionManager, sessionID string) (service.Session, error) {
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sess, err := sessions.Get(sessionID)
	if err != nil {
		// Fingerprint, never the raw id: session_id is a bearer token and this
		// string lands in the finish-call log line via grpc.error (#62 redaction).
		return nil, status.Errorf(codes.Aborted, "session not found: %s", common.FingerprintID(sessionID))
	}
	// Ownership check: reject if session belongs to a specific principal and
	// the caller is different (or unauthenticated under a session-owning server).
	ctxP, _ := principal.FromContext(ctx)
	if sess.Principal() != "" && ctxP != sess.Principal() {
		return nil, status.Error(codes.PermissionDenied, "session does not belong to the caller")
	}
	return sess, nil
}

// openStream resolves the session of a mount-lifetime stream and counts the
// stream against it; the caller defers closed. A stream must also end on
// sess.Done(), with errSessionEnded.
func openStream(ctx context.Context, sessions service.SessionManager, sessionID string) (sess service.Session, closed func(), err error) {
	sess, err = resolveSession(ctx, sessions, sessionID)
	if err != nil {
		return nil, nil, err
	}
	closed, ok := sess.OpenStream()
	if !ok {
		return nil, nil, status.Error(codes.ResourceExhausted, "too many streams for this session")
	}
	return sess, closed, nil
}

// errSessionEnded ends a stream whose session is gone. Aborted, as resolveSession
// says it: the client gets a new session, if it may, and opens the stream again.
var errSessionEnded = status.Error(codes.Aborted, "the session has ended")

// maxClientID bounds the identifiers a client makes up (request_id, wal_epoch).
// The server keeps them, thousands per session; clients send UUIDs.
const maxClientID = 128

func checkClientID(name, id string) error {
	if len(id) > maxClientID {
		return status.Errorf(codes.InvalidArgument, "%s is longer than %d bytes", name, maxClientID)
	}
	return nil
}

// refusal carries a reply that must not be saved (see withIdempotency).
type refusal struct{ reply any }

func (refusal) Error() string { return "refused on contention" }

// isRefusal: the operation was not done because another client holds the path
// and could not be asked to give it up in time.
func isRefusal(reply any) bool {
	r, ok := reply.(interface{ GetStatus() proto.FsError })
	return ok && r.GetStatus() == proto.FsError_FS_EAGAIN
}

// withIdempotency wraps do with the session's request_id dedup cache. An
// empty requestID is rejected with InvalidArgument — every mutating RPC
// must carry one. The generic parameter T is the concrete reply type so
// callers get a typed value back instead of any.
//
// A refusal is not saved: nothing was done, and the request may only have been
// refused because its connection broke while it waited. Sent again after the
// reconnect, it has to be tried again.
func withIdempotency[T any](sess service.Session, requestID string, do func() (T, error)) (T, error) {
	var zero T
	if requestID == "" {
		return zero, status.Error(codes.InvalidArgument, "request_id is required")
	}
	if err := checkClientID("request_id", requestID); err != nil {
		return zero, err
	}
	for {
		tried := false
		raw, err := sess.DoOnce(requestID, func() (any, error) {
			tried = true
			v, err := do()
			if err != nil {
				return nil, err
			}
			if isRefusal(v) {
				return nil, refusal{v}
			}
			return v, nil
		})
		var refused refusal
		if errors.As(err, &refused) {
			if !tried {
				continue // the refused one was an earlier attempt that was just ending
			}
			raw, err = refused.reply, nil
		}
		if err != nil {
			return zero, err
		}
		typed, ok := raw.(T)
		if !ok {
			return zero, status.Error(codes.Internal, "idempotency cache: unexpected reply type")
		}
		return typed, nil
	}
}
