package controller

import (
	"sync"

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
	sess, closed, err := openStream(stream.Context(), r.sessions, sessionID)
	if err != nil {
		return err
	}
	defer closed()
	// gRPC forbids concurrent Send on one stream: recalls (the registry) and
	// the hello reply (below) both go through this serialized send.
	var sendMu sync.Mutex
	send := func(m *proto.RecallMsg) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(m)
	}
	release := r.recalls.Register(sess.ID(), send)
	defer release()
	// Recv runs on its own goroutine so the handler also ends when the
	// stream's context does (server shutdown cancels it; a blocked Recv would
	// not notice). Returning tears the stream down, which unblocks Recv.
	type recvResult struct {
		ack *proto.RecallAck
		err error
	}
	acks := make(chan recvResult)
	ctx := stream.Context()
	go func() {
		for {
			ack, err := stream.Recv()
			select {
			case acks <- recvResult{ack, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		var ack *proto.RecallAck
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err() // cancelled: client gone or server shutting down
		case <-sess.Done():
			return errSessionEnded
		case res := <-acks:
			if res.err != nil {
				return res.err // EOF / cancel -> defer release() deregisters
			}
			ack = res.ack
		}
		if ack.GetRecallId() == 0 {
			// Hello: the WAL identity behind this session. Re-bind its grants
			// (dormant after a reap or a server restart) to this session so the
			// returning holder is not a contender of its own grant. Reclaim only
			// matches grants of this session's own principal.
			if err := checkClientID("wal_epoch", ack.GetWalEpoch()); err != nil {
				return err
			}
			if ack.GetWalEpoch() != "" && r.arbiter != nil {
				p := walPrincipal(stream.Context())
				r.arbiter.Reclaim(sess.ID(), p, ack.GetVolume(), ack.GetWalEpoch())
				// Tell the client which of its grants survived, so it drops
				// the ones fenced while it was away right now — not at its
				// next (failed) flush.
				if err := send(&proto.RecallMsg{
					HelloReply: true,
					HeldGens:   r.arbiter.HeldGens(p, ack.GetVolume(), ack.GetWalEpoch()),
					DeadGens:   r.arbiter.LostGens(p, ack.GetVolume(), ack.GetWalEpoch()),
				}); err != nil {
					return err
				}
			}
			continue
		}
		r.recalls.Ack(sess.ID(), ack.RecallId, ack.GetDone(), ack.GetFserr())
	}
}
