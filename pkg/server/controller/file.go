package controller

import (
	"context"
	"sync"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/delegation"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/hanwen/go-fuse/v3/fuse"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RpcFileServerImpl serves the fd-based RPC surface. Its handlers use three
// volume/file lookup seams with DIFFERENT trust levels — pick deliberately:
//
//   - VolumeService.BindIdentity (Open/Create): full trust path. Checks the
//     principal's ACL AND returns an identity-bound filesystem, so the op runs
//     with the caller's resolved credentials. REQUIRED whenever a path is
//     opened/created or attrs flow back to the client from a path lookup.
//
//   - sessionFile (all fd ops): authorization-by-possession. The fd was
//     authorized at Open/Create time under BindIdentity; sessionFile verifies
//     the caller owns the session AND that the fd belongs to request.Volume.
//     No re-bind: the fd carries its access rights (POSIX semantics).
//
//   - VolumeService.GetVolumeFileSystem (versionAfterPath only): RAW seam —
//     no ACL, no identity binding, runs as the server's own user. Safe ONLY
//     for the event-bus version probe, never for data returned to a client.
type RpcFileServerImpl struct {
	fsService service.VolumeService
	sessions  service.SessionManager
	metrics   *metrics.Metrics
	streamer  *service.ReadStreamer
	bus       serverio.EventBus
	arbiter   *delegation.Arbiter
	reopenMu  sync.Mutex // see reopenOwn
	finder
	proto.UnimplementedRpcFileServer
}

var _ proto.RpcFileServer = (*RpcFileServerImpl)(nil)

// NewRpcFileServer wires the file controller. When m is nil a fresh,
// unregistered *Metrics is substituted so callers (e.g. unit tests)
// don't need to plumb one through. frameSize bounds each ReadFrame
// emitted by the streaming Read handler.
// arbiter may be nil for tests that do not exercise delegation.
func NewRpcFileServer(fsService service.VolumeService, sessions service.SessionManager, m *metrics.Metrics, frameSize int, bus serverio.EventBus, arbiter *delegation.Arbiter) *RpcFileServerImpl {
	if m == nil {
		m = metrics.NewMetrics()
	}
	return &RpcFileServerImpl{
		fsService: fsService,
		sessions:  sessions,
		metrics:   m,
		streamer:  service.NewReadStreamer(frameSize),
		bus:       bus,
		arbiter:   arbiter,
		finder:    newFinder(),
	}
}

func (r *RpcFileServerImpl) Register(server *grpc.Server) {
	proto.RegisterRpcFileServer(server, r)
}

// emitMutatedFd emits the cache-invalidation event for a successful fd-based
// mutation (Write/Allocate/CopyFileRange), with the attributes of the open file
// itself: its path may name another file by now. Part of the controller-wide
// policy documented in emit.go: mutating handlers never call bus.Emit by hand.
// No subscribers → skip the stat and the emit entirely (see the PERF note in
// emit.go for the race semantics — this is the hottest gated site: every Write
// RPC lands here).
func (r *RpcFileServerImpl) emitMutatedFd(ctx context.Context, volume, path string, file vfs.File) {
	if !r.bus.HasSubscribers(volume) {
		return
	}
	r.bus.Emit(volume, mutated(ctx, path, fileAttr(file)))
}

// fileAttr is an open file's attributes, nil if they can't be read.
func fileAttr(file vfs.File) *fuse.Attr {
	var attr fuse.Attr
	if file.GetAttr(&attr) != fuse.OK {
		return nil
	}
	return &attr
}

// emitMutatedAttr is emitMutatedFd for handlers that already hold a fresh
// post-op attr (Create/WriteAndFlush stat the path for their replies anyway —
// re-statting would waste a syscall). A nil attr yields version 0; clients
// fall back to GetAttrIfChanged.
func (r *RpcFileServerImpl) emitMutatedAttr(ctx context.Context, volume, path string, attr *fuse.Attr) {
	if !r.bus.HasSubscribers(volume) {
		return
	}
	r.bus.Emit(volume, mutated(ctx, path, attr))
}

// sessionFile looks up fd in sess and enforces the fd↔volume binding recorded
// at Open/Create: an fd is only usable with the volume it was opened on. A
// mismatched volume is treated exactly like an unknown fd, so a caller cannot
// probe whether an fd exists by guessing volumes — and, transitively, every
// fd-based handler's versionAfterPath/bus.Emit runs against the fd's true
// volume only.
//
// A successful return holds a ref on the entry (Acquire), pinning the
// underlying File open for the op's duration even if a session reap or
// Release RPC removes the fd concurrently. EVERY caller must pair it with
// entry.ReleaseRef() on all paths — a leaked ref keeps the file open forever.
func sessionFile(sess service.Session, fd uint64, volume string) (*service.FileEntry, bool) {
	entry, ok := sess.GetFile(fd)
	if !ok || entry.Volume != volume || !entry.Acquire() {
		return nil, false
	}
	return entry, true
}

func (r *RpcFileServerImpl) Open(ctx context.Context, request *proto.OpenRequest) (*proto.OpenReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.OpenReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.OpenReply{Status: st}, nil
		}
		var file vfs.File
		var s syscall.Errno
		reply := &proto.OpenReply{Path: request.Path}
		if want := (vfs.FileID{Ino: request.Ino, Generation: request.Generation}); want.Ino == 0 {
			file, s = fs.Open(ctx, request.Path, request.Flags, createCaller(request.Caller))
		} else {
			var st proto.FsError
			if file, reply.Path, st = r.openAgain(ctx, fs, request, want); st != proto.FsError_FS_OK {
				return &proto.OpenReply{Status: st}, nil
			}
		}
		reply.Status = fserr.FromErrno(s)
		if s == fuse.OK {
			reply.Fd = sess.RegisterFile(request.Volume, reply.Path, file)
			if reply.Fd == 0 {
				reply.Status = proto.FsError_FS_EMFILE // per-session fd cap (or session reaped)
				return reply, nil
			}
			if err := r.stillAllowed(ctx, sess, request.Volume, reply.Fd); err != nil {
				return nil, err
			}
			var attr fuse.Attr
			if file.GetAttr(&attr) == fuse.OK {
				reply.Ino, reply.Generation = attr.Ino, attr.Flags
				reply.Attributes = toProtoAttr(&attr, &id)
			}
		}
		return reply, nil
	})
}

// openAgain opens the file want for a client that had it open before the server
// restarted: at the path the client knows if it is still there, else wherever
// it is now — another client may have renamed it, or put another file in its
// place, without this one having heard of it. It returns the name it was
// opened by. ESTALE means that the file is gone.
func (r *RpcFileServerImpl) openAgain(ctx context.Context, fs vfs.FileSystem, request *proto.OpenRequest, want vfs.FileID) (vfs.File, string, proto.FsError) {
	caller := createCaller(request.Caller)
	file, s := r.openSame(ctx, fs, request.Path, request.Flags, want, caller)
	if s == fuse.OK {
		return file, request.Path, proto.FsError_FS_OK
	}
	// Whatever the name gives now (a directory, a symlink, nothing), the error
	// is the file's own only if the name still leads to it.
	if attr, st := fs.GetAttr(ctx, request.Path, caller); st == fuse.OK && vfs.IDOf(attr) == want {
		return nil, "", fserr.FromErrno(s)
	}
	if !want.Known() {
		return nil, "", proto.FsError_FS_ESTALE // the number alone may be a later file's
	}
	name, s := r.find(ctx, fs, want, request.Path, caller)
	if s != fuse.OK {
		return nil, "", fserr.FromErrno(s)
	}
	if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, name); st != proto.FsError_FS_OK {
		return nil, "", st
	}
	file, s = r.openSame(ctx, fs, name, request.Flags, want, caller)
	return file, name, fserr.FromErrno(s)
}

// findTimeout bounds the search for one file. A volume whose directories the
// server has in memory is read at some hundred thousand names a second; one it
// has to read from a disk may not make it.
const findTimeout = 5 * time.Second

// finder is fs.Find, one at a time: a search reads the volume's directories, and
// a restart can make many clients look for a file at once.
type finder struct{ finding chan struct{} }

func newFinder() finder { return finder{finding: make(chan struct{}, 1)} }

func (r finder) find(ctx context.Context, fs vfs.FileSystem, want vfs.FileID, hint string, caller *fuse.Caller) (string, syscall.Errno) {
	select {
	case r.finding <- struct{}{}:
	case <-ctx.Done():
		return "", syscall.EINTR
	}
	defer func() { <-r.finding }()
	ctx, cancel := context.WithTimeout(ctx, findTimeout)
	defer cancel()
	return fs.Find(ctx, want, hint, caller)
}

// openSame opens name if it is the file want, and returns ESTALE if it is
// another one.
func (r *RpcFileServerImpl) openSame(ctx context.Context, fs vfs.FileSystem, name string, flags uint32, want vfs.FileID, caller *fuse.Caller) (vfs.File, syscall.Errno) {
	file, s := fs.Open(ctx, name, flags, caller)
	if s == syscall.EACCES {
		file, s = r.reopenOwn(ctx, fs, name, flags, want, caller)
	}
	if s != fuse.OK {
		return nil, s
	}
	if attr := fileAttr(file); attr == nil || vfs.IDOf(attr) != want {
		file.Release()
		return nil, syscall.ESTALE
	}
	return file, fuse.OK
}

// reopenOwn opens a file the caller had open and may not open any more. A
// program can take away its own permission while it still uses the file (git
// does, for every object it writes), and only the owner of a file can give it
// back. So the permission is given back for the moment of the open, with the
// rights of the caller, whom the kernel stops if the file is not theirs.
func (r *RpcFileServerImpl) reopenOwn(ctx context.Context, fs vfs.FileSystem, name string, flags uint32, want vfs.FileID, caller *fuse.Caller) (vfs.File, syscall.Errno) {
	r.reopenMu.Lock() // another reopen of the file must not take the open mode for the real one
	defer r.reopenMu.Unlock()
	a, st := fs.GetAttr(ctx, name, caller)
	if st != fuse.OK {
		return nil, syscall.EACCES
	}
	if vfs.IDOf(a) != want {
		return nil, syscall.ESTALE
	}
	mode, needed := a.Mode&0o7777, uint32(syscall.S_IRUSR)
	switch flags & syscall.O_ACCMODE {
	case syscall.O_WRONLY:
		needed = syscall.S_IWUSR
	case syscall.O_RDWR:
		needed = syscall.S_IRUSR | syscall.S_IWUSR
	}
	if mode&needed == needed {
		return fs.Open(ctx, name, flags, caller) // not a matter of the owner's bits
	}
	if _, st := fs.SetAttr(ctx, name, &vfs.SetAttrIn{Valid: fuse.FATTR_MODE, Mode: mode | needed}, caller); st != fuse.OK {
		return nil, syscall.EACCES
	}
	file, st := fs.Open(ctx, name, flags, caller)
	if _, back := fs.SetAttr(ctx, name, &vfs.SetAttrIn{Valid: fuse.FATTR_MODE, Mode: mode}, caller); back != fuse.OK {
		log.Log.Warn("could not restore the mode of a reopened file", zap.String("path", name), zap.Error(back))
	}
	return file, st
}

// stillAllowed closes the new fd again when a reload took the volume away since
// the request was let in: the reload closes only the files it finds.
func (r *RpcFileServerImpl) stillAllowed(ctx context.Context, sess service.Session, volume string, fd uint64) error {
	err := r.fsService.PrincipalCanAccess(ctx, volume)
	if err != nil {
		sess.ReleaseFile(fd)
	}
	return err
}

func (r *RpcFileServerImpl) Create(ctx context.Context, request *proto.CreateRequest) (*proto.CreateReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.CreateReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.CreateReply{Status: st}, nil
		}
		file, s := fs.Create(ctx, request.Path, request.Flags, request.Mode, createCaller(request.Caller))
		reply := &proto.CreateReply{Status: fserr.FromErrno(s)}
		if s == fuse.OK {
			reply.Fd = sess.RegisterFile(request.Volume, request.Path, file)
			if reply.Fd == 0 {
				// The file WAS created; only the fd was refused. Report EMFILE
				// (the client sees open(O_CREAT) fail with "too many open files").
				reply.Status = proto.FsError_FS_EMFILE
				return reply, nil
			}
			if err := r.stillAllowed(ctx, sess, request.Volume, reply.Fd); err != nil {
				return nil, err
			}
			reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
			if attr, gst := fs.GetAttr(ctx, request.Path, createCaller(request.Caller)); gst == fuse.OK {
				reply.Attributes = toProtoAttr(attr, &id)
				r.emitMutatedAttr(ctx, request.Volume, request.Path, attr)
			} else {
				r.emitMutatedAttr(ctx, request.Volume, request.Path, nil)
			}
		}
		return reply, nil
	})
}

// Read is server-streaming: the server emits one ReadFrame per chunk of at
// most ServerConfig.FrameSizeBytes, followed by a terminal frame whose
// Status carries the final FUSE result (typically OK or an errno). The
// streaming loop lives in service.ReadStreamer; this handler is a thin
// resolve+delegate.
func (r *RpcFileServerImpl) Read(request *proto.ReadRequest, stream proto.RpcFile_ReadServer) error {
	sess, err := resolveSession(stream.Context(), r.sessions, request.SessionId)
	if err != nil {
		return err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		// Surface bad-fd (or an fd↔volume mismatch) as a terminal status frame
		// rather than a transport error so the client gets a clean errno
		// through the FUSE layer.
		return stream.Send(&proto.ReadFrame{Status: proto.FsError_FS_EBADF})
	}
	// Held for the whole stream: fileRead closures below run until the
	// streamer finishes.
	defer entry.ReleaseRef()

	// Arbitrate before reading: a foreign delegation covering this path may
	// hold deferred (WAL) state this reader would otherwise miss. Recall it —
	// the handoff barrier guarantees the holder's flush is durable before we
	// proceed. Self-access is a no-op inside OnMutation.
	if st := arbitrateContention(stream.Context(), r.arbiter, request.SessionId, request.Volume, entry.Path()); st != proto.FsError_FS_OK {
		return stream.Send(&proto.ReadFrame{Status: st})
	}

	fileRead := func(buf []byte, off int64) (int, syscall.Errno) {
		res, st := entry.File.Read(buf, off)
		if st != fuse.OK {
			return 0, st
		}
		out, st := res.Bytes(buf)
		if st != fuse.OK {
			return 0, st
		}
		// ReadResult.Bytes may return a slice that does not alias buf (e.g. an
		// in-memory FS handing back its own backing array); in that case copy
		// into buf so the streamer's `buf[:n]` slicing reads the right bytes.
		// The loopback FS we actually serve Preads straight into buf and
		// returns buf[:n], so out already aliases buf — copying there is a
		// self-overlapping memmove of the whole frame for no gain. Skip it.
		n := len(out)
		if n > 0 && len(buf) > 0 && &out[0] != &buf[0] {
			n = copy(buf, out)
		}
		return n, fuse.OK
	}
	emit := func(data []byte, st syscall.Errno) error {
		if len(data) > 0 {
			r.metrics.BytesAdd(request.Volume, "out", float64(len(data)))
		}
		return stream.Send(&proto.ReadFrame{Data: data, Status: fserr.FromErrno(st)})
	}
	return r.streamer.Stream(stream.Context(), int(request.Size), request.Offset, fileRead, emit)
}

// Write writes request.Data at request.Offset. A repeated request_id returns the
// first reply without writing again; the fd ref is taken inside the closure, so
// that a replay does not need the fd any more.
func (r *RpcFileServerImpl) Write(ctx context.Context, request *proto.WriteRequest) (*proto.WriteReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.WriteReply, error) {
		entry, ok := sessionFile(sess, request.Fd, request.Volume)
		if !ok {
			return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
		}
		defer entry.ReleaseRef()
		// A foreign delegation on this path requires a recall; if it fails the
		// contender gets FS_EAGAIN (not saved, see withIdempotency).
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, entry.Path()); st != proto.FsError_FS_OK {
			return &proto.WriteReply{Status: st}, nil
		}
		n, st := entry.File.Write(request.Data, request.Offset)
		if st != fuse.OK {
			return &proto.WriteReply{Status: fserr.FromErrno(st)}, nil
		}
		r.metrics.BytesAdd(request.Volume, "in", float64(n))
		r.emitMutatedFd(ctx, request.Volume, entry.Path(), entry.File)
		return &proto.WriteReply{
			Written: n,
			Status:  proto.FsError_FS_OK,
			Grant:   grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation),
		}, nil
	})
}

func (r *RpcFileServerImpl) Fsync(ctx context.Context, request *proto.FsyncRequest) (*proto.FsyncReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
	}
	defer entry.ReleaseRef()
	return &proto.FsyncReply{Status: fserr.FromErrno(entry.File.Fsync(int(request.Flags)))}, nil
}

func (r *RpcFileServerImpl) Release(ctx context.Context, request *proto.ReleaseRequest) (*proto.ReleaseReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	// ReleaseFile no-ops (and does not move the open-files gauge) when the fd
	// is already gone, so a retried Release is harmless. The sessionFile guard
	// keeps a cross-volume Release from touching another volume's fd.
	//
	// Ref math: sessionFile acquired one ref on top of the table's (refs=2);
	// ReleaseFile drops the table ref (refs=1); our ReleaseRef drops the last
	// one and performs the actual File.Release — unless another op is still
	// in flight on the fd, in which case that op's ReleaseRef closes it.
	if entry, ok := sessionFile(sess, request.Fd, request.Volume); ok {
		sess.ReleaseFile(request.Fd)
		entry.ReleaseRef()
	}
	return &proto.ReleaseReply{}, nil
}

func (r *RpcFileServerImpl) Flush(ctx context.Context, request *proto.FlushRequest) (*proto.FlushReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
	}
	defer entry.ReleaseRef()
	return &proto.FlushReply{Status: fserr.FromErrno(entry.File.Flush())}, nil
}

func lockFromProto(lk *proto.FileLock) (*fuse.FileLock, error) {
	if lk == nil {
		return nil, status.Error(codes.InvalidArgument, "lk is required")
	}
	return &fuse.FileLock{Start: lk.Start, End: lk.End, Typ: fsconv.LockTypeFromProto(lk.Typ), Pid: lk.Pid}, nil
}

func (r *RpcFileServerImpl) GetLk(ctx context.Context, request *proto.GetLkRequest) (*proto.GetLkReply, error) {
	lock, err := lockFromProto(request.Lk)
	if err != nil {
		return nil, err
	}
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
	}
	defer entry.ReleaseRef()
	out := &fuse.FileLock{}
	s := entry.File.GetLk(request.Owner, lock, request.Flags, out)
	return &proto.GetLkReply{
		Lk:     &proto.FileLock{Start: out.Start, End: out.End, Typ: fsconv.LockTypeToProto(out.Typ), Pid: out.Pid},
		Status: fserr.FromErrno(s),
	}, nil
}

func (r *RpcFileServerImpl) SetLk(ctx context.Context, request *proto.SetLkRequest) (*proto.SetLkReply, error) {
	lock, err := lockFromProto(request.Lk)
	if err != nil {
		return nil, err
	}
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
	}
	defer entry.ReleaseRef()
	return &proto.SetLkReply{Status: fserr.FromErrno(entry.File.SetLk(request.Owner, lock, request.Flags))}, nil
}

func (r *RpcFileServerImpl) SetLkw(ctx context.Context, request *proto.SetLkwRequest) (*proto.SetLkwReply, error) {
	lock, err := lockFromProto(request.Lk)
	if err != nil {
		return nil, err
	}
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
	}
	defer entry.ReleaseRef()
	return &proto.SetLkwReply{Status: fserr.FromErrno(entry.File.SetLkw(ctx, request.Owner, lock, request.Flags))}, nil
}

// WriteAndFlush writes data at offset (if any) then flushes the fd, in one RPC.
// A write error short-circuits the flush and is what close() will see. The
// reply carries the post-op Attr so the client needn't re-stat.
//
// Idempotency: a retried RPC replays the cached reply, non-OK in-band statuses
// included; only transport-level errors skip the cache. The fd ref is acquired
// INSIDE the closure: a replay must not touch the fd table at all, since after a
// reconnect the fd may be long released.
func (r *RpcFileServerImpl) WriteAndFlush(ctx context.Context, req *proto.WriteAndFlushRequest) (*proto.WriteAndFlushReply, error) {
	sess, err := resolveSession(ctx, r.sessions, req.SessionId)
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, req.RequestId, func() (*proto.WriteAndFlushReply, error) {
		entry, ok := sessionFile(sess, req.Fd, req.Volume)
		if !ok {
			// EBADF in-reply (not a transport error) keeps the errno visible at the
			// FUSE layer. Covers both an unknown fd and an fd↔volume mismatch.
			return &proto.WriteAndFlushReply{Status: proto.FsError_FS_EBADF}, nil
		}
		// Held for the whole write+flush+stat — released when the closure returns.
		defer entry.ReleaseRef()
		// Arbitrate before writing: a foreign delegation covering entry.Path() requires a
		// recall; if it fails the contender gets FS_EAGAIN and must retry with a fresh
		// request_id. Same pattern as Write/Allocate.
		if st := arbitrateContention(ctx, r.arbiter, req.SessionId, req.Volume, entry.Path()); st != proto.FsError_FS_OK {
			return &proto.WriteAndFlushReply{Status: st}, nil
		}
		reply := &proto.WriteAndFlushReply{}
		if len(req.Data) > 0 {
			n, st := entry.File.Write(req.Data, req.Offset)
			if st != fuse.OK {
				reply.Status = fserr.FromErrno(st)
				return reply, nil // write error: skip flush, surface at close()
			}
			reply.Written = n
		}
		st := entry.File.Flush()
		reply.Status = fserr.FromErrno(st)
		// final_attr is advisory and currently unused by the client (FUSE FLUSH
		// returns no attrs to the kernel). A client that consumes it for a
		// caller-scoped view would need a Caller field on WriteAndFlushRequest.
		attr := fileAttr(entry.File)
		if attr != nil {
			reply.FinalAttr = toProtoAttr(attr, nil)
		}
		if st == fuse.OK {
			r.emitMutatedAttr(ctx, req.Volume, entry.Path(), attr)
		}
		return reply, nil
	})
}

func (r *RpcFileServerImpl) Allocate(ctx context.Context, request *proto.AllocateRequest) (*proto.AllocateReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "fd %d not found in session", request.Fd)
	}
	defer entry.ReleaseRef()
	path := entry.Path()
	if path == "" {
		path = request.Path
	}
	if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, path); st != proto.FsError_FS_OK {
		return &proto.AllocateReply{Status: st}, nil
	}
	s := entry.File.Allocate(request.Off, request.Size, request.Mode)
	reply := &proto.AllocateReply{Status: fserr.FromErrno(s)}
	if s == fuse.OK {
		r.emitMutatedFd(ctx, request.Volume, path, entry.File)
		reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
	}
	return reply, nil
}

// CopyFileRange copies length bytes between two open handles entirely on
// the server — the whole point of the RPC is that no file data crosses
// the wire. Errnos travel in-reply (WriteAndFlush convention): EBADF for a
// handle the session doesn't own, EINVAL for nonzero flags (per
// copy_file_range(2), flags must be 0). No identity re-bind: permission
// was checked at Open and the fds carry their access rights, same trust
// model as Read/Write/Allocate. sessionFile's ref pins BOTH entries open
// for the whole chunk loop — a concurrent reap defers the close until the
// copy finishes.
//
// Idempotency: a non-empty request_id replays the cached reply (bytes_copied
// included) instead of redoing the copy. Both fd refs are acquired INSIDE the
// closure, so a cache-hit replay never touches the fd table — the fds may be
// long released by the time a reconnect retry lands. The flags gate stays
// outside the wrap: pure deterministic validation, nothing worth caching.
func (r *RpcFileServerImpl) CopyFileRange(ctx context.Context, request *proto.CopyFileRangeRequest) (*proto.CopyFileRangeReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	if request.Flags != 0 {
		return &proto.CopyFileRangeReply{Status: proto.FsError_FS_EINVAL}, nil
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.CopyFileRangeReply, error) {
		srcEntry, ok := sessionFile(sess, request.FdIn, request.Volume)
		if !ok {
			return &proto.CopyFileRangeReply{Status: proto.FsError_FS_EBADF}, nil
		}
		defer srcEntry.ReleaseRef()
		dstEntry, ok := sessionFile(sess, request.FdOut, request.Volume)
		if !ok {
			return &proto.CopyFileRangeReply{Status: proto.FsError_FS_EBADF}, nil
		}
		defer dstEntry.ReleaseRef()
		// Arbitrate BOTH endpoints. The destination is written (same pattern as
		// Write/Allocate); the SOURCE is read server-side — a foreign delegation
		// covering it may hold deferred WAL state, and copying without a recall
		// would propagate stale source bytes into the destination. Short-circuit
		// on recall failure either way.
		srcPath := srcEntry.Path()
		if srcPath == "" {
			srcPath = request.PathIn
		}
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, srcPath); st != proto.FsError_FS_OK {
			return &proto.CopyFileRangeReply{Status: st}, nil
		}
		dstPath := dstEntry.Path()
		if dstPath == "" {
			dstPath = request.PathOut
		}
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, dstPath); st != proto.FsError_FS_OK {
			return &proto.CopyFileRangeReply{Status: st}, nil
		}
		copied, st := serverio.CopyFileRange(srcEntry.File, dstEntry.File, request.OffIn, request.OffOut, request.Length)
		if st == fuse.OK && copied > 0 {
			path := dstEntry.Path()
			if path == "" {
				path = request.PathOut
			}
			r.emitMutatedFd(ctx, request.Volume, path, dstEntry.File)
		}
		return &proto.CopyFileRangeReply{BytesCopied: copied, Status: fserr.FromErrno(st)}, nil
	})
}

// Lseek probes hole geometry on an open handle. Only SEEK_DATA/SEEK_HOLE
// are valid on the wire — the kernel resolves SET/CUR/END itself and
// never sends them through FUSE. Safe on the shared server fd: Read and
// Write are pread/pwrite-based (offset-less), and each lseek(2) call
// atomically returns its result.
// FGetAttr is fstat on a session fd: the attributes of the open file itself,
// whatever its name (if any) is now. Used for orphaned inodes (#264).
func (r *RpcFileServerImpl) FGetAttr(ctx context.Context, request *proto.FGetAttrRequest) (*proto.FGetAttrReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	_, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return &proto.FGetAttrReply{Status: proto.FsError_FS_EBADF}, nil
	}
	defer entry.ReleaseRef()
	var attr fuse.Attr
	if st := entry.File.GetAttr(&attr); st != fuse.OK {
		return &proto.FGetAttrReply{Status: fserr.FromErrno(st)}, nil
	}
	return &proto.FGetAttrReply{Attributes: toProtoAttr(&attr, &id), Status: proto.FsError_FS_OK}, nil
}

// FSetAttr is fchmod/fchown/ftruncate/futimens on a session fd, for orphaned
// inodes whose last-known path would resolve to the wrong file (#270). It runs
// under the caller's identity: these calls check ownership at call time, and
// session fd ops otherwise run with the server's credentials. No change event
// is emitted — an orphan has no name other clients could have cached.
func (r *RpcFileServerImpl) FSetAttr(ctx context.Context, request *proto.FSetAttrRequest) (*proto.FSetAttrReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return &proto.FSetAttrReply{Status: proto.FsError_FS_EBADF}, nil
	}
	defer entry.ReleaseRef()
	path := entry.Path()
	if path != "" {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, path); st != proto.FsError_FS_OK {
			return &proto.FSetAttrReply{Status: st}, nil
		}
	}
	in := wireSetAttrIn(request.Valid, request.Mode, request.Uid, request.Gid, request.Size, request.Atime, request.Mtime)
	var st syscall.Errno
	var mutated bool
	if rs := fs.RunAs(ctx, func() { mutated, st = entry.File.SetAttr(in) }); rs != fuse.OK {
		return &proto.FSetAttrReply{Status: fserr.FromErrno(rs)}, nil
	}
	if mutated && path != "" { // even if a later field failed
		r.emitMutatedFd(ctx, request.Volume, path, entry.File)
	}
	if st != fuse.OK {
		return &proto.FSetAttrReply{Status: fserr.FromErrno(st)}, nil
	}
	reply := &proto.FSetAttrReply{Status: proto.FsError_FS_OK}
	var attr fuse.Attr
	if gst := entry.File.GetAttr(&attr); gst == fuse.OK {
		reply.Attributes = toProtoAttr(&attr, &id)
	}
	return reply, nil
}

func (r *RpcFileServerImpl) Lseek(ctx context.Context, request *proto.LseekRequest) (*proto.LseekReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	if request.Whence != proto.SeekWhence_SEEK_WHENCE_DATA && request.Whence != proto.SeekWhence_SEEK_WHENCE_HOLE {
		return &proto.LseekReply{Status: proto.FsError_FS_EINVAL}, nil
	}
	entry, ok := sessionFile(sess, request.Fd, request.Volume)
	if !ok {
		return &proto.LseekReply{Status: proto.FsError_FS_EBADF}, nil
	}
	defer entry.ReleaseRef()
	if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, entry.Path()); st != proto.FsError_FS_OK {
		return &proto.LseekReply{Status: st}, nil
	}
	off, st := serverio.Lseek(entry.File, request.Offset, uint32(fsconv.WhenceFromProto(request.Whence)))
	return &proto.LseekReply{Offset: off, Status: fserr.FromErrno(st)}, nil
}
