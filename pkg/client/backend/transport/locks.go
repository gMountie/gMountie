package transport

import (
	"context"
	"sync"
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
	// Closing a file unlocks it, and a killed process must not wait for that
	// while the server is away. Its files are closed next, which drops the lock.
	ctx = withInterruptible(ctx)
	// The lock is given up or changed: what was written under it must be on the
	// server before the next holder reads the file.
	if st := b.drainPathWriters(ctx, h.path.Get()); st != proto.FsError_FS_OK {
		return st
	}
	// close() does not wait for the server, so a holder that gave its lock up by
	// closing the file may still have it there. Then ask once more.
	w := b.releases.watch(h.path.Get())
	defer w.stop()
	st := b.setLk(ctx, h, owner, lk, flags)
	if st == proto.FsError_FS_EAGAIN && w.wait(ctx) {
		st = b.setLk(ctx, h, owner, lk, flags)
	}
	return st
}

func (b *BackendClient) setLk(ctx context.Context, h *grpcFileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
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
	b.lockGranted(h, res.Status)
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
			b.lockGranted(h, res.Status)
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

// lockGranted: whoever gets a lock sees what the holder before wrote, so nothing
// read ahead of it may be used; and a handle that has held a lock is not reopened
// behind the application's back (see reclaimIfStale).
func (b *BackendClient) lockGranted(h *grpcFileHandle, st proto.FsError) {
	if st == proto.FsError_FS_OK {
		h.locked.Store(true)
		b.resetReadahead(h)
	}
}

// releaseLog tells a lock request about the closes of the same file that were
// under way while it was refused.
type releaseLog struct {
	mu    sync.Mutex
	paths map[string]*pathReleases
}

type pathReleases struct {
	users    int           // releases under way and watchers
	inflight int           // releases under way
	finished uint64        // releases done
	idle     chan struct{} // closed when inflight drops to 0; nil without one
}

func (l *releaseLog) enter(path string) *pathReleases {
	if l.paths == nil {
		l.paths = make(map[string]*pathReleases)
	}
	p := l.paths[path]
	if p == nil {
		p = &pathReleases{}
		l.paths[path] = p
	}
	p.users++
	return p
}

func (l *releaseLog) leave(path string, p *pathReleases) {
	if p.users--; p.users == 0 {
		delete(l.paths, path)
	}
}

// begin records a release; the func it returns ends it.
func (l *releaseLog) begin(path string) func() {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.enter(path)
	if p.inflight++; p.inflight == 1 {
		p.idle = make(chan struct{})
	}
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		p.finished++
		if p.inflight--; p.inflight == 0 {
			close(p.idle)
			p.idle = nil
		}
		l.leave(path, p)
	}
}

type releaseWatch struct {
	log    *releaseLog
	path   string
	p      *pathReleases
	before uint64
}

func (l *releaseLog) watch(path string) *releaseWatch {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.enter(path)
	return &releaseWatch{log: l, path: path, p: p, before: p.finished}
}

func (w *releaseWatch) stop() {
	w.log.mu.Lock()
	defer w.log.mu.Unlock()
	w.log.leave(w.path, w.p)
}

// wait reports whether the file was released since watch, after waiting for the
// releases that are still under way.
func (w *releaseWatch) wait(ctx context.Context) bool {
	w.log.mu.Lock()
	idle, finished := w.p.idle, w.p.finished
	w.log.mu.Unlock()
	if idle == nil {
		return finished != w.before
	}
	select {
	case <-idle:
		return true
	case <-ctx.Done():
		return false
	}
}
