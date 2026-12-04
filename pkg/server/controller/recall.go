package controller

import (
	"go.gmountie.dev/gmountie/pkg/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Recall is the server side of the coherence control stream. The client opens
// it once per mount; the server pushes RecallMsg (via the RecallRegistry) and
// reads RecallAck. Registration is keyed by the session id from the stream
// context (gRPC metadata header, same source as Subscribe).
//
// The stream lifecycle mirrors Subscribe: the controller registers on entry,
// reads in a loop, and deregisters on exit (EOF/cancel). The defer ensures
// deregistration even if the send-path inside RecallRegistry errors.
//
// Security: the session is resolved via resolveSession (same ownership-enforcing
// helper used by all other handlers) before any registration occurs. This
// prevents a foreign principal from opening a Recall stream under another
// principal's session_id and receiving or acking their recalls.
func (r *RpcServerImpl) Recall(stream proto.RpcFs_RecallServer) error {
	if r.recalls == nil {
		// server.delegation.policy=off: no delegations exist to recall. The
		// client treats FailedPrecondition as "write caching unsupported" and
		// stops reopening the stream.
		return status.Error(codes.FailedPrecondition, "write caching is disabled on this server (server.delegation.policy=off)")
	}
	sessionID := sessionIDFromContext(stream.Context())
	if sessionID == "" {
		return status.Error(codes.Unauthenticated, "recall: no session")
	}
	// Ownership check: reject if the stream's authenticated principal does not
	// own the session (prevents cert-CN=bob from hijacking alice's recall stream).
	sess, err := resolveSession(stream.Context(), r.sessions, sessionID)
	if err != nil {
		return err
	}
	release := r.recalls.Register(sess.ID(), stream.Send)
	defer release()
	for {
		ack, err := stream.Recv()
		if err != nil {
			return err // EOF / cancel -> defer release() deregisters
		}
		if ack.GetRecallId() == 0 {
			// Hello: the WAL identity behind this session. Re-bind its grants
			// (dormant after a reap or a server restart) to this session so the
			// returning holder is not a contender of its own grant. Reclaim only
			// matches grants of this session's own principal.
			if ack.GetWalEpoch() != "" && r.arbiter != nil {
				r.arbiter.Reclaim(sess.ID(), walPrincipal(stream.Context()), ack.GetVolume(), ack.GetWalEpoch())
			}
			continue
		}
		r.recalls.Ack(sess.ID(), ack.RecallId, ack.GetDone(), ack.GetFserr())
	}
}
