package controller

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/proto"
)

// ReleaseDelegations is called by a client leaving cleanly (unmount after a
// successful final WAL flush): the delegations of its WAL identity are
// released instead of going dormant, so the next client does not wait
// reclaim_wait for a holder that is not coming back. Only the caller's own
// principal's grants can be released.
func (r *RpcServerImpl) ReleaseDelegations(ctx context.Context, req *proto.ReleaseDelegationsRequest) (*proto.ReleaseDelegationsReply, error) {
	if r.arbiter == nil {
		return &proto.ReleaseDelegationsReply{}, nil
	}
	if _, err := resolveSession(ctx, r.sessions, req.GetSessionId()); err != nil {
		return nil, err
	}
	n := r.arbiter.ReleaseIdentity(walPrincipal(ctx), req.GetVolume(), req.GetWalEpoch())
	return &proto.ReleaseDelegationsReply{Released: uint32(n)}, nil
}
