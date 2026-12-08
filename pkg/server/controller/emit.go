package controller

import (
	"context"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/hanwen/go-fuse/v3/fuse"
	"go.uber.org/zap"
)

// Cache-invalidation emission helpers.
//
// Client cache coherence depends on EVERY mutating RPC emitting an event on
// the bus — a handler that forgets the Emit compiles fine and silently serves
// stale data. To make that structurally hard, mutating handlers do not call
// r.bus.Emit by hand; they wrap the filesystem call in one of the helpers
// below, which couple "the mutation succeeded" to "the event fired":
//
//   - mutateEmit:       path mutation; event seeded with a fresh version stat.
//   - deleteEmit:       removal; event carries version 0 + KindDeleted.
//   - renameEmit:       rename; emits the old→new pair with the new path's version.
//   - emitMutatedAttr:  path mutation where the handler already holds a
//     fresh post-op attr (or knows the mutation happened but has no attr).
//
// POLICY: a new mutating RPC must route its filesystem call through one of
// these (or, for fd-based ops in file.go, through emitMutatedFd). If none
// fits, extend this file rather than inlining a bus.Emit in the handler.
//
// PERF: every helper gates on bus.HasSubscribers(volume). With nobody
// subscribed both the version-seeding stat and the emit are pure waste —
// every Write RPC otherwise paid an openat2+fstatat+close (under server
// credentials via the raw filesystem; the bound-fs paths in mutateEmit/
// renameEmit additionally paid a credential switch) for an event nobody
// received. Stats that also serve the
// RPC reply (statAttrsAndEmit, SetAttr/Create inlines) are NOT gated; only
// the emit is. The gate deliberately races with Subscribe: a client attaching
// between the check and the mutation misses that one event, which is harmless
// — a new subscriber starts in the Unverified state and revalidates every
// cached entry via GetAttrIfChanged before trusting it
// (docs/design/caching-and-consistency.md §4.2).

// mutateEmit runs op and, when it returns fuse.OK, emits the KindMutated
// event for (volume, path) seeded with a fresh version from versionAfter.
func (r *RpcServerImpl) mutateEmit(ctx context.Context, fs vfs.FileSystem, volume, path string, caller *proto.Caller, op func() syscall.Errno) syscall.Errno {
	s := op()
	if s == fuse.OK && r.bus.HasSubscribers(volume) {
		r.bus.Emit(volume, path, versionAfter(ctx, fs, path, caller), serverio.KindMutated, sessionIDFromContext(ctx))
	}
	return s
}

// deleteEmit runs op and, when it returns fuse.OK, emits the KindDeleted
// event for (volume, path). Deletions carry version 0 — there is nothing
// left to stat.
func (r *RpcServerImpl) deleteEmit(ctx context.Context, volume, path string, op func() syscall.Errno) syscall.Errno {
	s := op()
	if s == fuse.OK && r.bus.HasSubscribers(volume) {
		r.bus.Emit(volume, path, 0, serverio.KindDeleted, sessionIDFromContext(ctx))
	}
	return s
}

// emitMutatedAttr emits the KindMutated event for (volume, path) seeded from
// an attr the handler already holds — SetAttr stats the path for its reply
// attrs anyway, so re-statting via versionAfter would waste a syscall. A nil
// attr yields version 0; clients fall back to GetAttrIfChanged. Mirrors
// RpcFileServerImpl.emitMutatedAttr in file.go.
func (r *RpcServerImpl) emitMutatedAttr(ctx context.Context, volume, path string, attr *fuse.Attr) {
	if !r.bus.HasSubscribers(volume) {
		return
	}
	r.bus.Emit(volume, path, serverio.VersionFromAttr(attr), serverio.KindMutated, sessionIDFromContext(ctx))
}

// statAttrsAndEmit performs the ONE trailing stat shared by create-style
// handlers (Mkdir, Symlink) that need both reply attrs and an event seed from
// the same stat. On a successful stat it emits the mutation event seeded with
// the fresh attr and returns the proto attrs; on a stat failure it emits
// version 0 (clients revalidate via GetAttrIfChanged) and returns nil.
//
// SetAttr and Create are siblings that handle the same pattern but have
// different gating (mutated guard in SetAttr, fd-receiver in Create) —
// they inline the block directly rather than routing through this helper.
func (r *RpcServerImpl) statAttrsAndEmit(ctx context.Context, fs vfs.FileSystem, volume, path string, id *service.Identity, fctx *fuse.Caller) *proto.Attr {
	attr, gst := fs.GetAttr(ctx, path, fctx)
	if gst == fuse.OK {
		r.emitMutatedAttr(ctx, volume, path, attr)
		return toProtoAttr(attr, id)
	}
	// The mutation succeeded but the trailing stat failed: we return nil attrs
	// (partial-success contract) and the client falls back to a fresh Stat. This
	// is invisible without a log — and when the fallback Stat ALSO fails the user
	// sees an EIO on a just-created path. Log loudly so the errno is diagnosable.
	log.Log.Warn("post-op stat failed after successful mutation; returning nil attrs (client will fall back to Stat)",
		zap.String("path", path),
		zap.String("volume", volume),
		zap.String("fuse_status", gst.Error()),
		zap.Int("errno", int(gst)),
		zap.Uint32("caller_uid", fctx.Uid),
		zap.Uint32("caller_gid", fctx.Gid),
	)
	r.emitMutatedAttr(ctx, volume, path, nil)
	return nil
}

// linkAttrsAndEmit is statAttrsAndEmit for a new hard link: a mutation event
// for BOTH names — the new one appeared in its parent, and the old one's link
// count and ctime changed. The reply attrs come from the new name's stat.
func (r *RpcServerImpl) linkAttrsAndEmit(ctx context.Context, fs vfs.FileSystem, volume, oldName, newName string, id *service.Identity, fctx *fuse.Caller) *proto.Attr {
	pa := r.statAttrsAndEmit(ctx, fs, volume, newName, id, fctx)
	attr, gst := fs.GetAttr(ctx, oldName, fctx)
	if gst != fuse.OK {
		attr = nil // version 0: clients revalidate
	}
	r.emitMutatedAttr(ctx, volume, oldName, attr)
	return pa
}

// renameEmit runs op and, when it returns fuse.OK, re-points open fds under
// oldName (their later fd-op events and arbitration must name the new path)
// and emits the rename event for oldName→newName with the new path's fresh
// version.
// renameat2(2) flags accepted on the wire (Linux values).
const (
	renameNoReplace = 1 // RENAME_NOREPLACE
	renameExchange  = 2 // RENAME_EXCHANGE
)

// exchangeSentinel is a path no client can name (NUL is not a valid path
// byte): the open-file table swaps two names through it.
const exchangeSentinel = "\x00exchange"

// renameFlagsEmit applies a flagged rename (#262). NOREPLACE behaves like a
// rename when it succeeds. EXCHANGE swaps the two names: open files and both
// names' events are swapped/emitted both ways so every client drops both.
// Unknown or combined flags are refused with EINVAL — never silently run as
// an overwriting rename.
func (r *RpcServerImpl) renameFlagsEmit(ctx context.Context, fs vfs.FileSystem, volume string, op PathOp, fctx *fuse.Caller) syscall.Errno {
	if op.Flags != renameNoReplace && op.Flags != renameExchange {
		return fuse.EINVAL
	}
	if op.Flags == renameNoReplace {
		return r.renameEmit(ctx, fs, volume, op.OldName, op.NewName, op.Caller, func() syscall.Errno {
			return fs.Rename(ctx, op.OldName, op.NewName, op.Flags, fctx)
		})
	}
	s := fs.Rename(ctx, op.OldName, op.NewName, op.Flags, fctx)
	if s != fuse.OK {
		return s
	}
	if r.sessions != nil {
		r.sessions.RenameOpenFiles(volume, op.OldName, exchangeSentinel)
		r.sessions.RenameOpenFiles(volume, op.NewName, op.OldName)
		r.sessions.RenameOpenFiles(volume, exchangeSentinel, op.NewName)
	}
	if r.bus.HasSubscribers(volume) {
		sid := sessionIDFromContext(ctx)
		r.bus.EmitRename(volume, op.OldName, op.NewName, versionAfter(ctx, fs, op.NewName, op.Caller), sid)
		r.bus.EmitRename(volume, op.NewName, op.OldName, versionAfter(ctx, fs, op.OldName, op.Caller), sid)
	}
	return fuse.OK
}

func (r *RpcServerImpl) renameEmit(ctx context.Context, fs vfs.FileSystem, volume, oldName, newName string, caller *proto.Caller, op func() syscall.Errno) syscall.Errno {
	s := op()
	if s == fuse.OK && r.sessions != nil {
		r.sessions.RenameOpenFiles(volume, oldName, newName)
	}
	if s == fuse.OK && r.bus.HasSubscribers(volume) {
		r.bus.EmitRename(volume, oldName, newName, versionAfter(ctx, fs, newName, caller), sessionIDFromContext(ctx))
	}
	return s
}
