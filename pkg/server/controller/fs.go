package controller

import (
	"context"
	"strings"
	"syscall"
	"time"

	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/delegation"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/metrics"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/server/watermark"

	"github.com/hanwen/go-fuse/v3/fuse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RpcServerImpl struct {
	fsService service.VolumeService
	sessions  service.SessionManager
	bus       serverio.EventBus
	metrics   *metrics.Metrics
	arbiter   *delegation.Arbiter
	recalls   *delegation.RecallRegistry
	watermark watermark.Store
	proto.UnimplementedRpcFsServer
}

// Verify that RpcServerImpl implements proto.RpcFsServer
var _ proto.RpcFsServer = (*RpcServerImpl)(nil)

// NewGrpcServer creates a new gRPC server.
// m may be nil; subscribe metrics are no-ops when unset.
// arbiter and recalls may be nil for tests that do not exercise delegation.
// wm may be nil for tests that do not exercise the Apply streaming handler;
// calls to Apply will panic if wm is nil and Apply is invoked.
func NewGrpcServer(fsService service.VolumeService, sessions service.SessionManager, bus serverio.EventBus, m *metrics.Metrics, arbiter *delegation.Arbiter, recalls *delegation.RecallRegistry, wm watermark.Store) *RpcServerImpl {
	return &RpcServerImpl{
		fsService: fsService,
		sessions:  sessions,
		bus:       bus,
		metrics:   m,
		arbiter:   arbiter,
		recalls:   recalls,
		watermark: wm,
	}
}

// Register registers the gRPC server
func (r *RpcServerImpl) Register(server *grpc.Server) {
	proto.RegisterRpcFsServer(server, r)
}

func (r *RpcServerImpl) GetAttr(ctx context.Context, request *proto.GetAttrRequest) (*proto.GetAttrReply, error) {
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	if st := arbitrateContention(ctx, r.arbiter, sessionIDFromContext(ctx), request.Volume, request.Path); st != proto.FsError_FS_OK {
		return &proto.GetAttrReply{Status: st}, nil
	}
	attr, st := fs.GetAttr(ctx, request.Path, createCaller(request.Caller))
	if attr == nil {
		return &proto.GetAttrReply{
			Status: fserr.FromErrno(st),
		}, nil
	}
	reply := &proto.GetAttrReply{
		Attributes: toProtoAttr(attr, &id),
		Status:     fserr.FromErrno(st),
	}
	return reply, nil
}

// Mkdir creates the directory and, on success, returns its attrs in the reply
// (create-style, like Create/SetAttr) so the client needs no trailing GetAttr.
func (r *RpcServerImpl) Mkdir(ctx context.Context, request *proto.MkdirRequest) (*proto.MkdirReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.MkdirReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.MkdirReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, &id, request.Volume, PathOp{
			Kind:   opMkdir,
			Path:   request.Path,
			Mode:   request.Mode,
			Caller: request.Caller,
		})
		if res.Status != fuse.OK {
			return &proto.MkdirReply{Status: applyOpProtoStatus(res.Status)}, nil //nolint:nilerr // the status (a syscall.Errno) goes in the reply
		}
		// ONE trailing stat serves both the reply attrs and the event seed —
		// see statAttrsAndEmit for the stat-fail partial-success contract.
		return &proto.MkdirReply{
			Status:     proto.FsError_FS_OK,
			Attributes: res.Attr,
			Grant:      grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation),
		}, nil
	})
}

func (r *RpcServerImpl) Rmdir(ctx context.Context, request *proto.RmdirRequest) (*proto.RmdirReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.RmdirReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.RmdirReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, nil, request.Volume, PathOp{
			Kind:   opRmdir,
			Path:   request.Path,
			Caller: request.Caller,
		})
		reply := &proto.RmdirReply{Status: applyOpProtoStatus(res.Status)}
		if res.Status == fuse.OK {
			reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
		}
		return reply, nil
	})
}

func (r *RpcServerImpl) Rename(ctx context.Context, request *proto.RenameRequest) (*proto.RenameReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.RenameReply, error) {
		// Cross-subtree rename may contend two delegations — arbitrate both.
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.OldName); st != proto.FsError_FS_OK {
			return &proto.RenameReply{Status: st}, nil
		}
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.NewName); st != proto.FsError_FS_OK {
			return &proto.RenameReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, nil, request.Volume, PathOp{
			Kind:    opRename,
			OldName: request.OldName,
			NewName: request.NewName,
			Flags:   request.Flags,
			Caller:  request.Caller,
		})
		reply := &proto.RenameReply{Status: applyOpProtoStatus(res.Status)}
		if res.Status == fuse.OK {
			reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
		}
		return reply, nil
	})
}

func (r *RpcServerImpl) Readlink(ctx context.Context, request *proto.ReadlinkRequest) (*proto.ReadlinkReply, error) {
	// Read-only path op, identity-bound like Access. Returns the link target
	// verbatim — confinement is enforced when something tries to FOLLOW it,
	// not when reading the link string itself.
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	if st := arbitrateContention(ctx, r.arbiter, sessionIDFromContext(ctx), request.Volume, request.Path); st != proto.FsError_FS_OK {
		return &proto.ReadlinkReply{Status: st}, nil
	}
	target, st := fs.Readlink(ctx, request.Path, createCaller(request.Caller))
	return &proto.ReadlinkReply{Target: target, Status: fserr.FromErrno(st)}, nil
}

// Symlink creates the link and, on success, returns the LINK's own attrs in
// the reply (lstat semantics — the confined FS does not follow the target),
// same create-style contract and partial-failure rules as Mkdir above.
func (r *RpcServerImpl) Symlink(ctx context.Context, request *proto.SymlinkRequest) (*proto.SymlinkReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.SymlinkReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.LinkPath); st != proto.FsError_FS_OK {
			return &proto.SymlinkReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, &id, request.Volume, PathOp{
			Kind:   opSymlink,
			Path:   request.LinkPath,
			Target: request.Target,
			Caller: request.Caller,
		})
		if res.Status != fuse.OK {
			return &proto.SymlinkReply{Status: applyOpProtoStatus(res.Status)}, nil //nolint:nilerr // the status (a syscall.Errno) goes in the reply
		}
		// ONE trailing stat for both reply attrs and event seed — see
		// statAttrsAndEmit for the stat-fail partial-success contract.
		return &proto.SymlinkReply{
			Status:     proto.FsError_FS_OK,
			Attributes: res.Attr,
			Grant:      grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation),
		}, nil
	})
}

// Link creates a hard link (link(2)): new_path becomes another name of the
// file at old_path. Both names are arbitrated — the link changes the existing
// file (its link count) and adds a name to new_path's parent.
func (r *RpcServerImpl) Link(ctx context.Context, request *proto.LinkRequest) (*proto.LinkReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.LinkReply, error) {
		for _, p := range []string{request.OldPath, request.NewPath} {
			if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, p); st != proto.FsError_FS_OK {
				return &proto.LinkReply{Status: st}, nil
			}
		}
		res := r.applyPathOp(ctx, fs, &id, request.Volume, PathOp{
			Kind:    opLink,
			OldName: request.OldPath,
			NewName: request.NewPath,
			Caller:  request.Caller,
		})
		if res.Status != fuse.OK {
			return &proto.LinkReply{Status: applyOpProtoStatus(res.Status)}, nil //nolint:nilerr // the status (a syscall.Errno) goes in the reply
		}
		return &proto.LinkReply{
			Status:     proto.FsError_FS_OK,
			Attributes: res.Attr,
			Grant:      grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation),
		}, nil
	})
}

// readDirBatchSize bounds a single ReadDirBatch message. 512 entries keeps a
// worst-case batch (long names + full attrs) comfortably under the default
// 4 MiB gRPC message limit while large directories still need few messages.
const readDirBatchSize = 512

// ReadDir streams a directory listing in batches, optionally with per-entry
// attributes (READDIRPLUS). Read-only — no session/request_id, mirroring
// GetAttr. The fuse status travels in-band: on a filesystem failure the
// stream carries ONE terminal batch with the status and the RPC itself
// succeeds; only bind errors surface as gRPC errors (matching GetAttr).
func (r *RpcServerImpl) ReadDir(req *proto.ReadDirRequest, stream proto.RpcFs_ReadDirServer) error {
	fs, id, err := r.fsService.BindIdentity(stream.Context(), req.Volume, CallerFromProto(req.Caller))
	if err != nil {
		return err
	}
	if st := arbitrateContention(stream.Context(), r.arbiter, sessionIDFromContext(stream.Context()), req.Volume, req.Path); st != proto.FsError_FS_OK {
		return stream.Send(&proto.ReadDirBatch{Status: st})
	}
	fctx := createCaller(req.Caller)
	send := func(entries []vfs.DirEntryPlus) error {
		batch := &proto.ReadDirBatch{Entries: make([]*proto.DirEntryPlus, len(entries))}
		for i, e := range entries {
			batch.Entries[i] = &proto.DirEntryPlus{
				Entry: &proto.DirEntry{
					Mode: e.Entry.Mode,
					Name: e.Entry.Name,
					Ino:  e.Entry.Ino,
					Off:  e.Entry.Off,
				},
				Attributes:  toProtoAttr(e.Attr, &id), // nil Attr -> nil Attributes
				XattrListed: e.XattrListed,
				XattrNames:  e.XattrNames,
			}
		}
		return stream.Send(batch)
	}
	// Stream the listing as it is read: a large directory is never held in
	// memory whole, and the first batch leaves before the last entry is read.
	sent := 0
	emit := func(chunk []vfs.DirEntryPlus) error {
		sent++
		return send(chunk)
	}
	st, sendErr := fs.ReadDir(stream.Context(), req.Path, vfs.ReadDirOptions{
		Plus: req.Plus, Xattr: req.WithXattr, Batch: readDirBatchSize,
	}, fctx, emit)
	if sendErr != nil {
		return sendErr
	}
	if st != fuse.OK {
		// In-band status; after earlier batches it ends the listing (the
		// client checks every batch's status).
		return stream.Send(&proto.ReadDirBatch{Status: fserr.FromErrno(st)})
	}
	if sent == 0 {
		// An EMPTY directory still sends one empty OK batch so the client can
		// distinguish success-empty from a stream that produced nothing.
		return send(nil)
	}
	return nil
}

func (r *RpcServerImpl) StatFs(ctx context.Context, request *proto.StatFsRequest) (*proto.StatFsReply, error) {
	// StatFsRequest carries no Caller — statvfs is filesystem-wide and
	// identity-agnostic. Bind under the volume's default identity (nil caller).
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, nil)
	if err != nil {
		return nil, err
	}
	statfs := fs.StatFs(ctx, request.Path)
	if statfs == nil {
		return nil, status.Errorf(codes.NotFound, "statfs: filesystem returned no data for path %q", request.Path)
	}
	reply := &proto.StatFsReply{
		Blocks:  statfs.Blocks,
		Bfree:   statfs.Bfree,
		Bavail:  statfs.Bavail,
		Files:   statfs.Files,
		Ffree:   statfs.Ffree,
		Bsize:   statfs.Bsize,
		Namelen: statfs.NameLen,
		Frsize:  statfs.Frsize,
	}
	return reply, nil
}

func (r *RpcServerImpl) Unlink(ctx context.Context, request *proto.UnlinkRequest) (*proto.UnlinkReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.UnlinkReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.UnlinkReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, nil, request.Volume, PathOp{
			Kind:   opUnlink,
			Path:   request.Path,
			Caller: request.Caller,
		})
		reply := &proto.UnlinkReply{Status: applyOpProtoStatus(res.Status)}
		if res.Status == fuse.OK {
			reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
		}
		return reply, nil
	})
}

func (r *RpcServerImpl) Access(ctx context.Context, request *proto.AccessRequest) (*proto.AccessReply, error) {
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	if st := arbitrateContention(ctx, r.arbiter, sessionIDFromContext(ctx), request.Volume, request.Path); st != proto.FsError_FS_OK {
		return &proto.AccessReply{Status: st}, nil
	}
	st := fs.Access(ctx, request.Path, request.Mode, createCaller(request.Caller))
	return &proto.AccessReply{Status: fserr.FromErrno(st)}, nil
}

// FsyncPath makes a file or directory durable on the server's disk (see
// FsyncPathRequest). Not a mutation: no cache-invalidation event, no
// delegation arbitration (a foreign holder's pending writes are not the
// caller's to make durable).
func (r *RpcServerImpl) FsyncPath(ctx context.Context, request *proto.FsyncPathRequest) (*proto.FsyncPathReply, error) {
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	st := fs.FsyncPath(ctx, request.Path, request.Datasync, createCaller(request.Caller))
	return &proto.FsyncPathReply{Status: fserr.FromErrno(st)}, nil
}

// fileTimeToTime maps a wire FileTime to a Go time pointer. A nil input yields
// nil (UTIME_OMIT — leave that timestamp unchanged).
func fileTimeToTime(ft *proto.FileTime) *time.Time {
	if ft == nil {
		return nil
	}
	t := time.Unix(int64(ft.Sec), int64(ft.Nsec))
	return &t
}

// SetAttr applies any combination of settable attributes in ONE RPC,
// replacing the removed per-field Truncate/Chmod/Chown/Utimens
// round-trips. request.Valid mirrors FUSE
// FATTR_* — the wire contract pins the exact values go-fuse exports
// (1=MODE 2=UID 4=GID 8=SIZE 16=ATIME 32=MTIME), so the fuse constants are
// used directly. Fields apply size→mode→owner→times; the first non-OK status
// aborts the rest and travels in-band in Status.
// On success the reply carries the final attrs (populated when the trailing
// stat succeeds, nil otherwise; Status stays OK either way), so the client
// needs no trailing GetAttr — and that same stat seeds the mutation event.
func (r *RpcServerImpl) SetAttr(ctx context.Context, request *proto.SetAttrRequest) (*proto.SetAttrReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.SetAttrReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.SetAttrReply{Status: st}, nil
		}
		res := r.applySetAttrOp(ctx, fs, &id, request.Volume, request)
		if res.Status != fuse.OK {
			return &proto.SetAttrReply{Status: applyOpProtoStatus(res.Status)}, nil //nolint:nilerr // the status (a syscall.Errno) goes in the reply
		}
		return &proto.SetAttrReply{
			Status:     proto.FsError_FS_OK,
			Attributes: res.Attr,
			Grant:      grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation),
		}, nil
	})
}

// applySetAttr applies the attribute changes selected by request.Valid in the
// wire-contract order size→mode→owner→times, stopping at the first non-OK
// status (vfs.SetAttrIn). mutated reports whether any step succeeded before
// returning, so a partial failure can still invalidate client caches.
func applySetAttr(ctx context.Context, fs vfs.FileSystem, request *proto.SetAttrRequest, fctx *fuse.Caller) (st syscall.Errno, mutated bool) {
	mutated, st = fs.SetAttr(ctx, request.Path, wireSetAttrIn(request.Valid, request.Mode, request.Uid, request.Gid, request.Size, request.Atime, request.Mtime), fctx)
	return st, mutated
}

// wireSetAttrIn converts a wire attribute change (SetAttr, FSetAttr). An
// unset time stays nil: UTIME_OMIT, leave it unchanged.
func wireSetAttrIn(valid, mode, uid, gid uint32, size uint64, atime, mtime *proto.FileTime) *vfs.SetAttrIn {
	return &vfs.SetAttrIn{
		Valid: valid, Size: size, Mode: mode, Uid: uid, Gid: gid,
		Atime: fileTimeToTime(atime), Mtime: fileTimeToTime(mtime),
	}
}

// ----- Extended attributes -----

// xattrWriteAllowed reports whether attr may be WRITTEN through the wire
// protocol. The server process may run privileged and setfsuid does not
// drop capabilities, so a client must not be able to plant trusted.* or
// security.* (e.g. security.capability — file capabilities) xattrs on
// server-side files. Only namespaces a regular user could safely own are
// writable: user.* and the POSIX ACL pair. Reads stay unfiltered.
func xattrWriteAllowed(attr string) bool {
	return strings.HasPrefix(attr, "user.") ||
		attr == "system.posix_acl_access" ||
		attr == "system.posix_acl_default"
}

func (r *RpcServerImpl) GetXAttr(ctx context.Context, request *proto.GetXAttrRequest) (*proto.GetXAttrReply, error) {
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	if st := arbitrateContention(ctx, r.arbiter, sessionIDFromContext(ctx), request.Volume, request.Path); st != proto.FsError_FS_OK {
		return &proto.GetXAttrReply{Status: st}, nil
	}
	data, st := fs.GetXAttr(ctx, request.Path, request.Attribute, createCaller(request.Caller))
	return &proto.GetXAttrReply{Data: data, Status: fserr.FromErrno(st)}, nil
}

func (r *RpcServerImpl) SetXAttr(ctx context.Context, request *proto.SetXAttrRequest) (*proto.SetXAttrReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	if !xattrWriteAllowed(request.Attribute) {
		return &proto.SetXAttrReply{Status: proto.FsError_FS_EPERM}, nil
	}
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.SetXAttrReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.SetXAttrReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, nil, request.Volume, PathOp{
			Kind:   opSetXAttr,
			Path:   request.Path,
			XAttr:  request.Attribute,
			XData:  request.Data,
			XFlags: int(request.Flags),
			Caller: request.Caller,
		})
		reply := &proto.SetXAttrReply{Status: applyOpProtoStatus(res.Status)}
		if res.Status == fuse.OK {
			reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
		}
		return reply, nil
	})
}

func (r *RpcServerImpl) RemoveXAttr(ctx context.Context, request *proto.RemoveXAttrRequest) (*proto.RemoveXAttrReply, error) {
	sess, err := resolveSession(ctx, r.sessions, request.SessionId)
	if err != nil {
		return nil, err
	}
	if !xattrWriteAllowed(request.Attribute) {
		return &proto.RemoveXAttrReply{Status: proto.FsError_FS_EPERM}, nil
	}
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	return withIdempotency(sess, request.RequestId, func() (*proto.RemoveXAttrReply, error) {
		if st := arbitrateContention(ctx, r.arbiter, request.SessionId, request.Volume, request.Path); st != proto.FsError_FS_OK {
			return &proto.RemoveXAttrReply{Status: st}, nil
		}
		res := r.applyPathOp(ctx, fs, nil, request.Volume, PathOp{
			Kind:   opRemoveXAttr,
			Path:   request.Path,
			XAttr:  request.Attribute,
			Caller: request.Caller,
		})
		reply := &proto.RemoveXAttrReply{Status: applyOpProtoStatus(res.Status)}
		if res.Status == fuse.OK {
			reply.Grant = grantFor(ctx, r.arbiter, request.SessionId, request.Volume, request.Delegation)
		}
		return reply, nil
	})
}

// ListXAttr is read-only and identity-bound like GetXAttr — no session or
// idempotency machinery.
func (r *RpcServerImpl) ListXAttr(ctx context.Context, request *proto.ListXAttrRequest) (*proto.ListXAttrReply, error) {
	fs, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	if st := arbitrateContention(ctx, r.arbiter, sessionIDFromContext(ctx), request.Volume, request.Path); st != proto.FsError_FS_OK {
		return &proto.ListXAttrReply{Status: st}, nil
	}
	attrs, st := fs.ListXAttr(ctx, request.Path, createCaller(request.Caller))
	return &proto.ListXAttrReply{Attributes: attrs, Status: fserr.FromErrno(st)}, nil
}

func (r *RpcServerImpl) GetAttrIfChanged(ctx context.Context, request *proto.GetAttrIfChangedRequest) (*proto.GetAttrIfChangedReply, error) {
	// Identity-bound like GetAttr: this serves file attrs to the client, so it
	// must enforce the principal's permissions — otherwise a client could skip
	// the identity-checked GetAttr and read metadata by polling here. The wire
	// Caller is honored in passthrough mode (so the cache revalidation runs as
	// the real uid/gid instead of anon); mapped modes use the ctx principal
	// and ignore Caller.
	fs, id, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return nil, err
	}
	// GetAttrIfChangedReply carries no Status field (proto-frozen — no wire
	// changes in this plan), so unlike every other read handler here, a
	// recall failure can't travel in-band as FS_EAGAIN. codes.Unavailable is
	// this handler's native failure channel already (see the stat-failure
	// branch below) and is exactly the code retryOp treats as transient for
	// classIdempotentRead, so the client re-issues the whole call — including
	// arbitration — within rpc.retry_window. That is the same "back off and
	// retry" contract FS_EAGAIN carries elsewhere, delivered the only way
	// this RPC's reply allows. A persistently failing recall spins the client's
	// rpc.retry_window before degrading to a direct GetAttr (which surfaces
	// FS_EAGAIN in-band) — bounded, expected latency difference.
	if st := arbitrateContention(ctx, r.arbiter, sessionIDFromContext(ctx), request.Volume, request.Path); st != proto.FsError_FS_OK {
		return nil, status.Error(codes.Unavailable, "delegation recall failed; retry")
	}
	attr, st := fs.GetAttr(ctx, request.Path, createCaller(request.Caller))
	if st != fuse.OK || attr == nil {
		if st == fuse.ENOENT {
			return nil, status.Error(codes.NotFound, "path not found")
		}
		return nil, status.Errorf(codes.Internal, "stat failed: %d", st)
	}
	v := serverio.VersionFromAttr(attr)
	if v == request.KnownVersion {
		return &proto.GetAttrIfChangedReply{NotModified: true}, nil
	}
	return &proto.GetAttrIfChangedReply{
		NotModified: false,
		Attrs:       toProtoAttr(attr, &id),
	}, nil
}
