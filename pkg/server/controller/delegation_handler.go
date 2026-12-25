package controller

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/delegation"
	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

// arbitrateContention enforces recall-on-contention for any contending op at
// (volume, path) — reads included (a Phase-2 holder may have deferred state a
// reader would miss), not just mutations. The arbitration domain is scoped by
// volume: a delegation on another volume never contends. Returns FS_OK when
// arb is nil (delegation disabled) or when the path is free (or owned by
// contender). Returns FS_EAGAIN when a recall fails/times out — the contender
// must back off. Nothing was done then, so withIdempotency does not save the
// refusal: the same request_id is tried again.
func arbitrateContention(ctx context.Context, arb *delegation.Arbiter, sessionID, volume, path string) proto.FsError {
	if arb == nil {
		return proto.FsError_FS_OK
	}
	if err := arb.OnMutationCtx(ctx, sessionID, volume, path); err != nil {
		log.Log.Warn("delegation recall failed; contending op rejected",
			zap.String("volume", volume), zap.String("path", path), zap.Error(err))
		return proto.FsError_FS_EAGAIN
	}
	return proto.FsError_FS_OK
}

// grantFor evaluates a piggybacked delegation request (nil-safe).
// Returns nil when arb is nil, or the request carries no root or an epoch that
// is too long.
//
// The grant is keyed by the WAL identity (principal, volume, wal_epoch). The
// principal is the AUTHENTICATED principal of the request (walPrincipal) —
// the same derivation Apply uses for its watermark/fence key and the Recall
// hello uses to reclaim, so a fence or a reclaim always finds the grant.
// (Handlers used to pass the bound identity's principal, which is empty on a
// non-root server's best-effort identity path.)
func grantFor(ctx context.Context, arb *delegation.Arbiter, sessionID, volume string, req *proto.DelegationRequest) *proto.DelegationGrant {
	if arb == nil || req.GetRoot() == "" || checkClientID("wal_epoch", req.GetWalEpoch()) != nil {
		return nil
	}
	return arb.Request(sessionID, req.GetRoot(), walPrincipal(ctx), volume, req.GetWalEpoch())
}

// walPrincipal is the principal that owns a client's WAL identity: the
// authenticated principal of the request (basic-auth user, mTLS cert CN; ""
// without auth). resolveSession guarantees it equals the session's principal.
func walPrincipal(ctx context.Context) string {
	p, _ := principal.FromContext(ctx)
	return p
}
