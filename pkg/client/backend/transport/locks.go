package transport

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// GetLk queries the lock state for a region of the file. classFdOp: a lock-state
// query is a pure read, idempotent within the session, so a transient error
// retries; on a session change the fd (and its locks) are gone and retryOp stops
// — so a missed reply can't leave us reasoning about a phantom lock on a dead fd.
func (b *BackendClient) GetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32, out *backend.FileLock) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	res, err := retryOp(h.client, ctx, "GetLk", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.GetLkReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.GetLk(ctx, &proto.GetLkRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				Owner:     owner,
				Flags:     flags,
				Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: GetLk", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	if res.Lk != nil {
		*out = backend.FileLock{Start: res.Lk.Start, End: res.Lk.End, Typ: fsconv.LockTypeFromProto(res.Lk.Typ), Pid: res.Lk.Pid}
	}
	return res.Status
}

// SetLk attempts a non-blocking lock acquisition (fcntl(F_SETLK)). classFdOp:
// re-applying the same (owner, region, type) lock on the same fd within the
// session is idempotent, so a transient error retries; a session change kills
// the fd (and any locks it held) and retryOp stops — see GetLk.
func (b *BackendClient) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	res, err := retryOp(h.client, ctx, "SetLk", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.SetLkReply, error) {
			if st := h.reclaimIfStale(ctx); st != proto.FsError_FS_OK {
				return nil, errFromStatus(st)
			}
			snap := h.state.Load()
			return h.fileClient.SetLk(ctx, &proto.SetLkRequest{
				Volume:    h.volume,
				Fd:        snap.fd,
				Owner:     owner,
				Flags:     flags,
				Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
				SessionId: snap.sessionID,
			}, grpc.WaitForReady(true))
		})
	if err != nil {
		log.Log.Error("error in call: SetLk", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	return res.Status
}

// SetLkw attempts a blocking lock acquisition (fcntl(F_SETLKW)). Not routed
// through retryOp: the blocking wait must stay cancellable (see the inline note
// below) rather than be detached and retried.
func (b *BackendClient) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// SetLkw is a BLOCKING lock acquisition (F_SETLKW): keep it cancellable so
	// a signal can interrupt a stuck wait, rather than detaching it from the
	// caller's cancellation the way retryOp does for every other op.
	ctx2, cancel := context.WithTimeout(ctx, h.ioTimeout)
	defer cancel()
	if reclaimSt := h.reclaimIfStale(ctx2); reclaimSt != proto.FsError_FS_OK {
		return reclaimSt
	}
	snap := h.state.Load()
	res, err := h.fileClient.SetLkw(ctx2, &proto.SetLkwRequest{
		Volume:    h.volume,
		Fd:        snap.fd,
		Owner:     owner,
		Flags:     flags,
		Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
		SessionId: snap.sessionID,
	})
	if err != nil {
		log.Log.Error("error in call: SetLkw", zap.String("path", h.path.Get()), zap.Error(err))
		return fdOpStatus(err)
	}
	return res.Status
}
