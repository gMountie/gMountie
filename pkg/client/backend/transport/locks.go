package transport

import (
	"context"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
	// The lock is given up or changed: what was written under it must be on the
	// server before the next holder reads the file.
	if st := b.drainPathWriters(ctx, h.path.Get()); st != proto.FsError_FS_OK {
		return st
	}
	res, err := retryOp(h.client, ctx, "SetLk", classFdOp, h.ioTimeout,
		func(ctx context.Context) (*proto.SetLkReply, error) {
			if err := h.reclaimIfStale(ctx); err != nil {
				return nil, err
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
// through retryOp: the wait has no time limit, as another process may hold the
// lock for hours, and a signal must end it at once. The RPC does have one, so
// it is repeated; the server drops an abandoned wait, and asking again for a
// lock this owner already got is harmless. A server that stops answering fails
// the wait after the retry window.
func (b *BackendClient) SetLkw(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	h := resolveHandle(fh)
	if h == nil {
		return proto.FsError_FS_EBADF
	}
	// See SetLk. An unlock arrives here too (F_SETLKW with F_UNLCK).
	if st := b.drainPathWriters(ctx, h.path.Get()); st != proto.FsError_FS_OK {
		return st
	}
	var failingSince time.Time
	for {
		res, err := b.setLkwOnce(ctx, h, owner, lk, flags)
		if err == nil {
			return res.Status
		}
		switch {
		case ctx.Err() != nil:
			return proto.FsError_FS_EINTR
		case h.client.Lifetime().Err() != nil || !isRetryableGrpcError(err):
			log.Log.Error("error in call: SetLkw", zap.String("path", h.path.Get()), zap.Error(err))
			return fdOpStatus(err)
		case status.Code(err) == codes.DeadlineExceeded:
			failingSince = time.Time{} // still waiting for the lock
			continue
		case failingSince.IsZero():
			failingSince = time.Now()
		}
		if time.Since(failingSince) >= h.client.RetryWindow() {
			log.Log.Error("error in call: SetLkw", zap.String("path", h.path.Get()), zap.Error(err))
			return fdOpStatus(err)
		}
		select {
		case <-time.After(retryInitialDelay):
		case <-ctx.Done():
		case <-h.client.Lifetime().Done():
		}
	}
}

func (b *BackendClient) setLkwOnce(ctx context.Context, h *grpcFileHandle, owner uint64, lk *backend.FileLock, flags uint32) (*proto.SetLkwReply, error) {
	ctx, cancel := context.WithTimeout(ctx, h.ioTimeout)
	defer cancel()
	defer context.AfterFunc(h.client.Lifetime(), cancel)()
	if err := h.reclaimIfStale(ctx); err != nil {
		return nil, err
	}
	snap := h.state.Load()
	return h.fileClient.SetLkw(ctx, &proto.SetLkwRequest{
		Volume:    h.volume,
		Fd:        snap.fd,
		Owner:     owner,
		Flags:     flags,
		Lk:        &proto.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeToProto(lk.Typ), Pid: lk.Pid},
		SessionId: snap.sessionID,
	})
}
