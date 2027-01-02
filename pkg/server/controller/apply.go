package controller

// apply.go — server-side Apply streaming RPC handler.
//
// Apply is a client-streaming RPC: the client sends WalOp messages in seq order
// and half-closes; the server applies them in order and replies with a single
// terminal ApplyAck. It is the corruption-critical core of the WAL flush path.
//
// Invariants (a reviewer checks all of these):
//
//  1. Persist-before-ack: store.Advance(committed) completes (durable) BEFORE
//     stream.SendAndClose. The client drops WAL entries ≤ acked watermark; if
//     the server acked without persisting and then crashed, those entries would
//     be silently lost.
//
//  2. Dedup: an op whose seq ≤ the store watermark loaded at stream start is
//     skipped (no-op). Replaying a non-idempotent op (rename, exclusive create)
//     without dedup = corruption.
//
//  3. Ordered halt: on the first failing op, ops after it are NOT applied. The
//     ack carries the committed prefix + the failing seq; the caller replays
//     from (committed+1) on the next attempt.
//
//  4. Single (identity,volume) key per stream: seq is monotone per
//     (identity,volume) and the ack carries ONE watermark, so a batch must
//     belong to exactly one key. The key is derived from the first received op
//     and cached for the stream's lifetime.
//
//  5. Gen-fencing: an op whose gen is revoked halts the stream with ESTALE.
//     The revoked set is loaded at stream start and RELOADED whenever the
//     arbiter's fence epoch moves, so a gen fenced mid-stream (a contender
//     took the region over while this stream was applying) stops the stream
//     at its next op instead of letting the rest of the batch land.
//
//  6. Checkpoints: the watermark is advanced (durably) every
//     applyCheckpointOps applied ops, and best-effort when the stream breaks,
//     so a long batch cut off mid-way is not replayed from its start.
//
//  7. Repeats: a server that dies between applying an op and recording it gets
//     the op again, marked maybe_applied. Applying the ops since the last
//     checkpoint a second time must end in the same tree: repeatedOp settles the
//     ones that then fail, and replayGuard adds the checkpoints without which one
//     would succeed on the wrong file.
//
// Create, WriteOp, and all path ops are path-based (no client fd): the server
// opens/writes/closes a transient handle internally, using vfs.File.Flush
// then Release. All three emit cache-invalidation events so subscribers see
// the updated content when deferred writes land (same policy as unary handlers).
//
// ReleaseOp is a no-op marker today: it advances the watermark but has no
// filesystem side effect. The create/write ops already carry all the bytes;
// ReleaseOp merely records the full deferred lifecycle.

import (
	"context"
	"io"
	"syscall"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.gmountie.dev/gmountie/pkg/common/fsconv"
	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/delegation"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/server/watermark"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

// applyCheckpointOps is how many applied ops may pass between durable
// watermark advances within one Apply stream.
const applyCheckpointOps = 256

// Apply is the server handler for the Apply client-streaming RPC.
// See the package-level doc for the invariant contract.
func (r *RpcServerImpl) Apply(stream proto.RpcFs_ApplyServer) error {
	ctx := stream.Context()

	// Ownership check: derive session from stream context (same path as Recall).
	sessionID := sessionIDFromContext(ctx)
	if sessionID == "" {
		return status.Error(codes.Unauthenticated, "apply: no session")
	}
	sess, err := resolveSession(ctx, r.sessions, sessionID)
	if err != nil {
		return err
	}

	// Write caching disabled on this server (server.delegation.policy=off):
	// no grants were ever issued, so a client has nothing to Apply.
	if r.watermark == nil || r.arbiter == nil {
		return status.Error(codes.FailedPrecondition, "write caching is disabled on this server (server.delegation.policy=off)")
	}

	// committed tracks the highest seq successfully applied in this stream.
	// It is initialised to the store watermark once the first op is received
	// (and the (identity,volume) key is known). Before the first op it is 0,
	// but we do not call Advance with 0 before we have a key.
	var (
		committed   uint64
		wmKey       watermark.Key
		keyResolved bool
		revokedGens []uint64 // gen-fencing: reloaded when the fence epoch moves
		heldGens    []uint64 // gens this server issued to the stream's WAL identity (lazy; reloaded on a miss)
		fenceEpoch  uint64   // arbiter fence epoch revokedGens was loaded at
		fs          vfs.FileSystem
		id          service.Identity
		boundOwner  *proto.Owner // caller owner fs/id are bound to
		checkpoint  uint64       // watermark last durably advanced
		guard       replayGuard
	)

	// sendAck is the single exit path — always persists before acking.
	// It covers both the EOF success path and the ordered-halt failure path.
	sendAck := func(failedSeq uint64, fserror proto.FsError) error {
		if keyResolved {
			if advErr := r.watermark.Advance(wmKey, committed); advErr != nil {
				// Advance failed: do not ack — the caller will retry. Return
				// a transport error so the client knows the stream failed.
				return errors.Wrap(advErr, "apply: advance watermark")
			}
		}
		return stream.SendAndClose(&proto.ApplyAck{
			Watermark: committed,
			FailedSeq: failedSeq,
			Fserr:     fserror,
		})
	}

	for {
		op, err := stream.Recv()
		if err == nil {
			select {
			case <-sess.Done():
				err = errSessionEnded // its user may be gone: no further ops
			default:
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				// Normal half-close: all ops received. Persist then ack.
				return sendAck(0, proto.FsError_FS_OK)
			}
			// Transport error — no ack. Still record the applied prefix
			// (best-effort) so the client's retry does not re-apply it: the
			// ops landed, and a replayed rename/exclusive create is not
			// idempotent.
			if keyResolved && committed > checkpoint {
				if advErr := r.watermark.Advance(wmKey, committed); advErr != nil {
					log.Log.Warn("wal apply: recording the applied prefix of a broken stream failed",
						zap.Uint64("committed", committed), zap.Error(advErr))
				}
			}
			return errors.Wrap(err, "apply: recv")
		}

		// On the first op, resolve the (identity,volume) key and load the
		// durable watermark. All subsequent ops in this stream must use the
		// same key (single-watermark ack precludes multi-key batches).
		if !keyResolved {
			vol, caller := walOpVolumeCaller(op)
			if vol == "" {
				return status.Error(codes.InvalidArgument, "apply: first op has no volume")
			}
			var bindErr error
			fs, id, bindErr = r.fsService.BindIdentity(ctx, vol, CallerFromProto(caller))
			if bindErr != nil {
				return bindErr
			}
			boundOwner = caller.GetOwner()
			if err := checkClientID("wal_epoch", op.GetWalEpoch()); err != nil {
				return err
			}
			// Namespace the dedup watermark + revoked-gen fence by the client's
			// wal-epoch (carried on every WalOp): a fresh wal.db gets its own seq
			// space and is never dedup-skipped against a prior epoch's watermark.
			// All ops in one Apply stream share one epoch (one client wal.db).
			wmKey = watermark.Key{Identity: walPrincipal(ctx), Volume: vol, Epoch: op.GetWalEpoch()}

			// Load the durable watermark once. committed starts at the
			// persisted value so Advance at EOF is always monotone (a
			// full-replay batch that was already applied acks the last seq
			// again and Advance is a no-op). RevokedGens fences superseded
			// replays: any op tagged with a revoked gen is halted below.
			fenceEpoch = r.arbiter.FenceEpoch() // before the load: a revoke racing it forces a reload
			rec, getErr := r.watermark.Get(wmKey)
			if getErr != nil {
				return errors.Wrap(getErr, "apply: get watermark")
			}
			committed = rec.Watermark
			checkpoint = committed
			revokedGens = rec.RevokedGens
			keyResolved = true
			// A replay is its WAL identity speaking: reclaim that identity's
			// dormant grants for this session before arbitrating the ops, so a
			// returning holder is not a contender of its own grant (its ops
			// carry the same gen). A revoked gen's grant is no longer in the
			// table, so a fenced replay reclaims nothing (and is halted below).
			if r.arbiter != nil {
				r.arbiter.Reclaim(sessionID, wmKey.Identity, vol, op.GetWalEpoch())
			}
		}

		seq := op.Seq

		// Dedup: ops with seq ≤ committed (the durable watermark loaded at
		// stream start) are already applied — skip silently to prevent
		// double-apply of non-idempotent ops (rename, exclusive create).
		//
		// NOTE: "committed" holds the STORE watermark at stream start, not
		// the in-stream high-water mark. We do not re-advance the dedup
		// threshold mid-stream; the in-stream progress is tracked by
		// updating committed on each success below.
		if seq <= committed {
			continue
		}

		// Gen-fencing: if this op's delegation gen is in the durable
		// revoked-gens set, the client was superseded (machine-death + handoff)
		// and is replaying a stale WAL segment. Halt the batch at this point:
		// ack the committed prefix and signal the fence with FS_ESTALE so the
		// client discards its WAL from this op onward.
		//
		// Fence is checked AFTER dedup: ops already acked (seq ≤ watermark)
		// are skipped first — a recalling session's acked ops carry the
		// now-revoked gen but must not be fenced (they're already committed).
		//
		// gen == 0 is untagged (pre-fencing client) and is never fenced.
		if cur := r.arbiter.FenceEpoch(); cur != fenceEpoch {
			// A gen was revoked somewhere since the set was loaded: reload it
			// (cheap, and rare — only fences and releases move the epoch).
			fenceEpoch = cur
			rec, getErr := r.watermark.Get(wmKey)
			if getErr != nil {
				return errors.Wrap(getErr, "apply: reload revoked gens")
			}
			revokedGens = rec.RevokedGens
		}
		if opGen := op.Gen; opGen > 0 && isRevokedGen(opGen, revokedGens) {
			log.Log.Info("wal apply: op carries a fenced delegation gen; halting the stream (the client quarantines the rest)",
				zap.String("volume", wmKey.Volume), zap.Uint64("seq", seq), zap.Uint64("gen", opGen))
			if r.metrics != nil {
				r.metrics.WalApplyFencedInc(wmKey.Volume)
			}
			return sendAck(seq, proto.FsError_FS_ESTALE)
		}

		// Issued-gen check (#275): a tagged op is only authorized by a gen THIS
		// server issued to THIS WAL identity (principal, volume, wal_epoch) and
		// still holds. Every way a grant leaves the table (release, fence, TTL)
		// revokes its gen — caught just above — so a gen that is neither held
		// nor revoked was never issued here: the log belongs to another server
		// (a same-named volume elsewhere sharing the client's cache dir) or to
		// a wiped server state. Applying it would write that data into the
		// wrong volume. Halt like a fence: the client keeps the ops quarantined.
		// The held set is cached per stream and reloaded on a miss, so a grant
		// issued mid-stream still authorizes its ops.
		if opGen := op.Gen; opGen > 0 && !containsGen(heldGens, opGen) {
			heldGens = r.arbiter.HeldGens(wmKey.Identity, wmKey.Volume, wmKey.Epoch)
			if !containsGen(heldGens, opGen) {
				log.Log.Warn("wal apply: op carries a delegation gen this server never issued to this WAL identity (a log from another server, or from wiped server state); halting the stream — the client keeps the ops quarantined",
					zap.String("volume", wmKey.Volume), zap.String("wal_epoch", wmKey.Epoch),
					zap.Uint64("seq", seq), zap.Uint64("gen", opGen))
				if r.metrics != nil {
					r.metrics.WalApplyFencedInc(wmKey.Volume)
				}
				return sendAck(seq, proto.FsError_FS_ESTALE)
			}
		}

		// Arbitrate against FOREIGN delegations, exactly like the unary
		// mutating handlers. Normally a flushing client applies into its own
		// delegation (self-access no-op); this fires on the abnormal paths —
		// a stale startup replay into a region since delegated to someone
		// else, or ops recorded in a recall race. FS_EAGAIN is a TRANSIENT
		// ordered halt: the committed prefix is acked, the failed tail stays
		// in the client's WAL for retry (it is NOT a data-loss discard).
		if st := arbitrateApplyOp(ctx, r.arbiter, sessionID, wmKey.Volume, op); st != proto.FsError_FS_OK {
			return sendAck(seq, st)
		}

		// Each op runs as ITS caller: under the system/static identity modes
		// different local users map to different server identities, so the
		// stream's first caller must not apply everyone's ops.
		if _, caller := walOpVolumeCaller(op); !sameOwner(caller.GetOwner(), boundOwner) {
			var bindErr error
			fs, id, bindErr = r.fsService.BindIdentity(ctx, wmKey.Volume, CallerFromProto(caller))
			if bindErr != nil {
				return sendAckOrErr(sendAck, seq, bindErr)
			}
			boundOwner = caller.GetOwner()
		}

		if committed > checkpoint && guard.before(op) {
			if advErr := r.watermark.Advance(wmKey, committed); advErr != nil {
				return errors.Wrap(advErr, "apply: checkpoint watermark")
			}
			checkpoint = committed
			guard = replayGuard{}
		}

		// Dispatch the op.
		st := r.applyWalOp(ctx, fs, &id, sess, wmKey.Volume, op)
		if st != fuse.OK && op.GetMaybeApplied() {
			st = r.repeatedOp(ctx, fs, wmKey.Volume, op, st)
		}
		if st != fuse.OK {
			kind, path := walOpKindPath(op)
			if r.idempotentSkip(ctx, fs, op, st) {
				// The op's desired end-state already holds: a duplicate mkdir of an
				// existing directory (concurrent extraction racing a shared parent,
				// e.g. npm), a symlink of an existing symlink, or an unlink/rmdir of
				// an already-absent path. SKIP and advance — ordered-halting here
				// would discard this op AND every later op in the batch: the false
				// data loss + ENOENT cascade that broke `npm install`.
				log.Log.Debug("wal apply: idempotent op skipped (desired state already holds)",
					zap.Uint64("seq", seq), zap.String("op", kind), zap.String("path", path),
					zap.String("fserr", fserr.FromErrno(st).String()))
				committed = seq
				continue
			}
			// Ordered halt: persist committed prefix, then ack with failure info.
			// Logged loudly: a halt discards this op AND every op after it in the
			// batch, so a single genuine failure can drop thousands of un-flushed ops.
			log.Log.Warn("wal apply: op failed -> ordered halt (this op + all later ops in the batch are discarded)",
				zap.Uint64("seq", seq), zap.String("op", kind), zap.String("path", path),
				zap.String("fserr", fserr.FromErrno(st).String()), zap.Int("errno", int(st)))
			return sendAck(seq, fserr.FromErrno(st))
		}
		committed = seq
		if guard.after(op) || committed-checkpoint >= applyCheckpointOps {
			if advErr := r.watermark.Advance(wmKey, committed); advErr != nil {
				return errors.Wrap(advErr, "apply: checkpoint watermark")
			}
			checkpoint = committed
			guard = replayGuard{}
		}
	}
}

// sameOwner reports whether two callers' owners are the same uid/gid.
func sameOwner(a, b *proto.Owner) bool {
	return a.GetUid() == b.GetUid() && a.GetGid() == b.GetGid()
}

// sendAckOrErr halts the stream on a per-op identity bind failure: a gRPC
// status carrying a permission code is reported as an ordered halt with the
// matching fs error (the committed prefix is acked); anything else fails the
// stream.
func sendAckOrErr(sendAck func(uint64, proto.FsError) error, seq uint64, err error) error {
	switch status.Code(err) {
	case codes.PermissionDenied, codes.Unauthenticated:
		return sendAck(seq, proto.FsError_FS_EACCES)
	default:
		return err
	}
}

// applyWalOp dispatches a single WalOp to the appropriate fs-layer call.
// Returns fuse.OK on success; any other status triggers ordered halt.
//
// Path-based ops that the unary handlers handle via session fds (Create,
// WriteOp) are applied as transient open/write/close sequences here.
// ReleaseOp is a no-op marker (watermark advance only).
//
// The caller (applyWalOp's caller = Apply loop) is responsible for dedup,
// session ownership, and watermark advance — this function only does the
// fs call + event emission.
func (r *RpcServerImpl) applyWalOp(
	ctx context.Context,
	fs vfs.FileSystem,
	id *service.Identity,
	sess service.Session,
	volume string,
	op *proto.WalOp,
) syscall.Errno {
	switch v := op.Op.(type) {

	case *proto.WalOp_Create:
		return r.applyCreate(ctx, fs, id, volume, v.Create)

	case *proto.WalOp_Write:
		return r.applyWrite(ctx, fs, sess, volume, v.Write, op.GetSuperseded())

	case *proto.WalOp_Release:
		// ReleaseOp is a no-op marker: the bytes were already written by
		// prior Create/Write ops. The watermark advance in the Apply loop
		// records the lifecycle; no fs call is needed.
		return fuse.OK

	case *proto.WalOp_Mkdir:
		res := r.applyPathOp(ctx, fs, id, volume, PathOp{
			Kind:   opMkdir,
			Path:   v.Mkdir.Path,
			Mode:   v.Mkdir.Mode,
			Caller: v.Mkdir.Caller,
		})
		return res.Status

	case *proto.WalOp_Rmdir:
		res := r.applyPathOp(ctx, fs, nil, volume, PathOp{
			Kind:   opRmdir,
			Path:   v.Rmdir.Path,
			Caller: v.Rmdir.Caller,
		})
		return res.Status

	case *proto.WalOp_Unlink:
		res := r.applyPathOp(ctx, fs, nil, volume, PathOp{
			Kind:   opUnlink,
			Path:   v.Unlink.Path,
			Caller: v.Unlink.Caller,
		})
		return res.Status

	case *proto.WalOp_Rename:
		res := r.applyPathOp(ctx, fs, nil, volume, PathOp{
			Kind:    opRename,
			OldName: v.Rename.OldName,
			NewName: v.Rename.NewName,
			Caller:  v.Rename.Caller,
		})
		return res.Status

	case *proto.WalOp_Symlink:
		res := r.applyPathOp(ctx, fs, id, volume, PathOp{
			Kind:   opSymlink,
			Path:   v.Symlink.LinkPath,
			Target: v.Symlink.Target,
			Caller: v.Symlink.Caller,
		})
		return res.Status

	case *proto.WalOp_SetAttr:
		res := r.applySetAttrOp(ctx, fs, id, volume, v.SetAttr)
		return res.Status

	case *proto.WalOp_SetXattr:
		if !fsconv.XattrWritable(v.SetXattr.Attribute) {
			return fuse.EPERM
		}
		res := r.applyPathOp(ctx, fs, nil, volume, PathOp{
			Kind:   opSetXAttr,
			Path:   v.SetXattr.Path,
			XAttr:  v.SetXattr.Attribute,
			XData:  v.SetXattr.Data,
			XFlags: int(v.SetXattr.Flags),
			Caller: v.SetXattr.Caller,
		})
		return res.Status

	case *proto.WalOp_RemoveXattr:
		if !fsconv.XattrWritable(v.RemoveXattr.Attribute) {
			return fuse.EPERM
		}
		res := r.applyPathOp(ctx, fs, nil, volume, PathOp{
			Kind:   opRemoveXAttr,
			Path:   v.RemoveXattr.Path,
			XAttr:  v.RemoveXattr.Attribute,
			Caller: v.RemoveXattr.Caller,
		})
		return res.Status

	default:
		// Unknown oneof variant — treat as EIO (programming error, not a
		// client protocol error). Ordered halt will fire.
		return fuse.EIO
	}
}

// walOpKindPath returns a human-readable (kind, path) for a WalOp, for halt and
// idempotent-skip logging. Nil-safe via the generated proto getters.
func walOpKindPath(op *proto.WalOp) (string, string) {
	switch v := op.Op.(type) {
	case *proto.WalOp_Create:
		return "create", v.Create.GetPath()
	case *proto.WalOp_Write:
		return "write", v.Write.GetPath()
	case *proto.WalOp_Mkdir:
		return "mkdir", v.Mkdir.GetPath()
	case *proto.WalOp_Rmdir:
		return "rmdir", v.Rmdir.GetPath()
	case *proto.WalOp_Unlink:
		return "unlink", v.Unlink.GetPath()
	case *proto.WalOp_Rename:
		return "rename", v.Rename.GetOldName() + " -> " + v.Rename.GetNewName()
	case *proto.WalOp_Symlink:
		return "symlink", v.Symlink.GetLinkPath()
	case *proto.WalOp_SetAttr:
		return "setattr", v.SetAttr.GetPath()
	case *proto.WalOp_SetXattr:
		return "setxattr", v.SetXattr.GetPath()
	case *proto.WalOp_RemoveXattr:
		return "removexattr", v.RemoveXattr.GetPath()
	case *proto.WalOp_Release:
		return "release", ""
	}
	return "unknown", ""
}

// idempotentSkip reports whether a failed apply is a BENIGN idempotent no-op
// whose desired end-state already holds, so the Apply loop should skip it and
// advance the watermark rather than ordered-halt (which discards this op AND
// every later op in the batch). Scoped tightly to never mask a real failure:
//
//   - mkdir EEXIST  → only when a DIRECTORY already exists at the path (a non-dir
//     there is a real type conflict and still halts). Duplicate mkdirs are normal
//     under concurrent extraction (npm) racing to create a shared parent dir.
//   - symlink EEXIST → only when a SYMLINK already exists at the path.
//   - unlink/rmdir ENOENT → the path is already absent: deletion's desired state.
//
// rename and every other (kind, errno) pair still ordered-halt. The extra
// GetAttr runs only on the (rare) apply-error path, so its cost is negligible.
func (r *RpcServerImpl) idempotentSkip(ctx context.Context, fs vfs.FileSystem, op *proto.WalOp, st syscall.Errno) bool {
	errno := st
	switch v := op.Op.(type) {
	case *proto.WalOp_Mkdir:
		return errno == syscall.EEXIST &&
			existingFileMode(ctx, fs, v.Mkdir.GetPath(), v.Mkdir.GetCaller())&syscall.S_IFMT == syscall.S_IFDIR
	case *proto.WalOp_Symlink:
		return errno == syscall.EEXIST &&
			existingFileMode(ctx, fs, v.Symlink.GetLinkPath(), v.Symlink.GetCaller())&syscall.S_IFMT == syscall.S_IFLNK
	case *proto.WalOp_Unlink:
		return errno == syscall.ENOENT
	case *proto.WalOp_Rmdir:
		return errno == syscall.ENOENT
	}
	return false
}

// repeatedOp turns the failure st of an op that may have been applied before into
// success, if that is why it failed. Anything else stays a failure: the client
// then keeps the data.
func (r *RpcServerImpl) repeatedOp(ctx context.Context, fs vfs.FileSystem, volume string, op *proto.WalOp, st syscall.Errno) syscall.Errno {
	switch st {
	case syscall.EEXIST, syscall.EACCES, syscall.ENOENT, syscall.ENOTDIR, syscall.EISDIR, syscall.ENOTEMPTY, syscall.ENODATA:
	default:
		return st
	}
	exists := func(path string, caller *proto.Caller) bool { return existingFileMode(ctx, fs, path, caller) != 0 }
	switch v := op.Op.(type) {
	case *proto.WalOp_Create:
		// It is there from the first time: empty it, the writes follow again.
		if existingFileMode(ctx, fs, v.Create.GetPath(), v.Create.GetCaller())&syscall.S_IFMT == syscall.S_IFREG {
			return r.emptyFile(ctx, fs, volume, v.Create)
		}
	case *proto.WalOp_Rename:
		if st == syscall.ENOENT && exists(v.Rename.GetNewName(), v.Rename.GetCaller()) {
			return fuse.OK
		}
	case *proto.WalOp_Rmdir:
		if st == syscall.ENOTEMPTY {
			return fuse.OK // a later op made it again
		}
	}
	if op.GetSuperseded() && st != syscall.EACCES {
		return fuse.OK // the path is gone, or something else, because of a later op
	}
	return st
}

// emptyFile truncates the file that a repeated create finds.
func (r *RpcServerImpl) emptyFile(ctx context.Context, fs vfs.FileSystem, volume string, req *proto.CreateRequest) syscall.Errno {
	fctx := createCaller(req.Caller)
	file, st := openForDeferredWrite(ctx, fs, req.Path, vfs.FileID{}, fctx)
	if st != fuse.OK {
		return st
	}
	defer file.Release()
	if _, st := file.SetAttr(&vfs.SetAttrIn{Valid: fuse.FATTR_SIZE}); st != fuse.OK {
		return st
	}
	attr, _ := fs.GetAttr(ctx, req.Path, fctx)
	r.emitMutatedAttr(ctx, volume, req.Path, attr)
	return fuse.OK
}

// replayGuard tells when the ops applied since the last checkpoint must be
// recorded before the next one is applied, because applying them again on top of
// it would change the wrong file:
//   - "rename a b", then a new a: the repeated rename would move the new a;
//   - "write b", then "rename a b": the repeated write would go to the new b;
//   - "mkdir d", "rename d e": the repeated rename would find e in the way.
type replayGuard struct {
	moved   map[string]bool // renamed away
	changed map[string]bool // created or changed
	dirs    map[string]bool // made
}

// before reports whether a checkpoint has to come before op.
func (g *replayGuard) before(op *proto.WalOp) bool {
	switch v := op.Op.(type) {
	case *proto.WalOp_Create:
		return g.moved[v.Create.GetPath()]
	case *proto.WalOp_Mkdir:
		return g.moved[v.Mkdir.GetPath()]
	case *proto.WalOp_Symlink:
		return g.moved[v.Symlink.GetLinkPath()]
	case *proto.WalOp_Rename:
		to := v.Rename.GetNewName()
		return g.moved[to] || g.changed[to]
	}
	return false
}

// after notes that op was applied, and reports whether a checkpoint has to follow.
func (g *replayGuard) after(op *proto.WalOp) bool {
	add := func(m *map[string]bool, path string) {
		if *m == nil {
			*m = map[string]bool{}
		}
		(*m)[path] = true
	}
	switch v := op.Op.(type) {
	case *proto.WalOp_Create:
		add(&g.changed, v.Create.GetPath())
	case *proto.WalOp_Write:
		add(&g.changed, v.Write.GetPath())
	case *proto.WalOp_SetAttr:
		add(&g.changed, v.SetAttr.GetPath())
	case *proto.WalOp_SetXattr:
		add(&g.changed, v.SetXattr.GetPath())
	case *proto.WalOp_RemoveXattr:
		add(&g.changed, v.RemoveXattr.GetPath())
	case *proto.WalOp_Mkdir:
		add(&g.dirs, v.Mkdir.GetPath())
	case *proto.WalOp_Rename:
		add(&g.moved, v.Rename.GetOldName())
		add(&g.changed, v.Rename.GetNewName())
		return g.dirs[v.Rename.GetOldName()]
	}
	return false
}

// existingFileMode returns the full mode (including S_IFMT type bits) of path,
// or 0 if it cannot be stat'd. fs.GetAttr is lstat-style (does not follow the
// final symlink), so a symlink reports S_IFLNK.
func existingFileMode(ctx context.Context, fs vfs.FileSystem, path string, caller *proto.Caller) uint32 {
	attr, gst := fs.GetAttr(ctx, path, createCaller(caller))
	if gst != fuse.OK {
		return 0
	}
	return attr.Mode
}

// applyCreate applies a path-based file creation (the deferred form of the
// unary Create RPC). It opens a transient handle via fs.Create, then
// immediately Flush+Release — the file is created and closed in one step.
// No session fd is registered (Apply is path-based).
//
// On success, a cache-invalidation event is emitted (same policy as the
// unary Create handler in file.go).
func (r *RpcServerImpl) applyCreate(
	ctx context.Context,
	fs vfs.FileSystem,
	id *service.Identity,
	volume string,
	req *proto.CreateRequest,
) syscall.Errno {
	fctx := createCaller(req.Caller)
	file, st := fs.Create(ctx, req.Path, req.Flags, req.Mode, fctx)
	if st != fuse.OK {
		return st
	}
	// Flush ensures pending writes are visible; Release closes the handle.
	// We ignore Flush errors on a freshly-created empty file — the file
	// was created successfully and the content (if any) is written by
	// subsequent WriteOp entries.
	_ = file.Flush()
	file.Release()

	// Emit cache-invalidation (same contract as unary Create).
	if attr, gst := fs.GetAttr(ctx, req.Path, fctx); gst == fuse.OK {
		r.emitMutatedAttr(ctx, volume, req.Path, attr)
		_ = toProtoAttr(attr, id) // populate version token (return discarded here)
	} else {
		r.emitMutatedAttr(ctx, volume, req.Path, nil)
	}
	return fuse.OK
}

// applyWrite applies a path-based write (the deferred form of WriteAndFlush) to
// the file it was made on (see openDeferred), then Flush+Release.
//
// A cache-invalidation event is emitted after a successful write (same policy
// as applyCreate and applyPathOp): any subscriber holding the file read-only
// must see the updated content when deferred writes land.
func (r *RpcServerImpl) applyWrite(
	ctx context.Context,
	fs vfs.FileSystem,
	sess service.Session,
	volume string,
	req *proto.WriteOp,
	superseded bool,
) syscall.Errno {
	file, path, done, st := r.openDeferred(ctx, fs, sess, volume, req, superseded)
	if st != fuse.OK {
		return st
	}
	defer done()
	n, wst := file.Write(req.Data, req.Offset)
	if wst != fuse.OK {
		return wst
	}
	if int(n) != len(req.Data) {
		// Short write — treat as EIO; the caller will retry the whole batch.
		return fuse.EIO
	}
	_ = file.Flush()
	if r.bus.HasSubscribers(volume) {
		r.emitMutatedAttr(ctx, volume, path, fileAttr(file))
	}
	return fuse.OK
}

// openDeferred opens the file a deferred write was made on: by the name the
// client knew, if that still leads to it. Otherwise another client has renamed,
// replaced or deleted the file, and the write goes through a handle the client
// still has on it, or to wherever the file is now — never into the file that has
// the name instead. ENOENT means that it is gone. done closes the file.
//
// There is no O_CREAT (a preceding Create op must have made the file) and no
// O_TRUNC (the writes are positioned).
func (r *RpcServerImpl) openDeferred(
	ctx context.Context, fs vfs.FileSystem, sess service.Session, volume string, req *proto.WriteOp, superseded bool,
) (file vfs.File, path string, done func(), st syscall.Errno) {
	want := vfs.FileID{Ino: req.Ino, Generation: req.Generation}
	file, st = openThat(ctx, fs, req.Path, want, createCaller(req.Caller))
	if st == fuse.OK || want.Ino == 0 {
		return file, req.Path, func() { file.Release() }, st
	}
	if superseded {
		return nil, "", nil, syscall.ENOENT // it was there when this was first applied
	}
	held, appends := heldForWriting(sess, volume, want)
	if held == nil || appends {
		file, path, st = r.findDeferred(ctx, fs, sess, volume, req, want, st)
		if st == fuse.OK || held == nil {
			if held != nil {
				held.ReleaseRef()
			}
			return file, path, func() { file.Release() }, st
		}
	}
	if st := arbitrateContention(ctx, r.arbiter, sess.ID(), volume, held.Path()); st != proto.FsError_FS_OK {
		held.ReleaseRef()
		return nil, "", nil, fserr.ToErrno(st)
	}
	return held.File, held.Path(), held.ReleaseRef, fuse.OK
}

// findDeferred is openDeferred for a file that the client has no handle on, or
// none that writes where it is told to. opened is why the name did not do.
func (r *RpcServerImpl) findDeferred(
	ctx context.Context, fs vfs.FileSystem, sess service.Session, volume string, req *proto.WriteOp, want vfs.FileID, opened syscall.Errno,
) (vfs.File, string, syscall.Errno) {
	caller := createCaller(req.Caller)
	if attr, st := fs.GetAttr(ctx, req.Path, caller); st == fuse.OK && want.Is(attr) {
		return nil, "", opened // the name is right, so the error is the file's own
	}
	if !want.Known() {
		return nil, "", syscall.ENOENT
	}
	name, st := r.find(ctx, fs, want, req.Path, caller)
	if st != fuse.OK {
		return nil, "", syscall.ENOENT
	}
	if st := arbitrateContention(ctx, r.arbiter, sess.ID(), volume, name); st != proto.FsError_FS_OK {
		return nil, "", fserr.ToErrno(st)
	}
	file, st := openThat(ctx, fs, name, want, caller)
	if st == syscall.ESTALE {
		st = syscall.ENOENT
	}
	return file, name, st
}

// openThat opens name for a deferred write, ESTALE if it is not the file want.
func openThat(ctx context.Context, fs vfs.FileSystem, name string, want vfs.FileID, caller *fuse.Caller) (vfs.File, syscall.Errno) {
	f, st := openForDeferredWrite(ctx, fs, name, want, caller)
	if st == fuse.OK && want.Ino != 0 && !want.Is(fileAttr(f)) {
		f.Release()
		return nil, syscall.ESTALE
	}
	return f, st
}

// heldForWriting returns an open file of the client's that is want and can be
// written, with a ref for the caller, or nil. appends: it writes at the end of the
// file, whatever the offset; there is no better one.
func heldForWriting(sess service.Session, volume string, want vfs.FileID) (best *service.FileEntry, appends bool) {
	for _, e := range sess.FilesOf(volume, want) {
		flags, ok := serverio.OpenFlags(e.File)
		app := flags&syscall.O_APPEND != 0
		if !ok || flags&syscall.O_ACCMODE == syscall.O_RDONLY || best != nil && (app || !appends) {
			e.ReleaseRef()
			continue
		}
		if best != nil {
			best.ReleaseRef()
		}
		best, appends = e, app
	}
	return best, appends
}

// openForDeferredWrite opens path O_WRONLY for a deferred write, with an
// owner override. On the client the write went through an fd opened when the
// file was created (or before a chmod), and POSIX lets such an fd write
// whatever the mode bits now say — git creates its object and pack files
// 0444 and then writes them. Replaying the write re-opens the path, which the
// mode refuses (EACCES), so the writes were quarantined and the repository
// corrupted. Like knfsd's owner override, a refused open by the file's owner
// briefly grants owner write (u+w), opens, and restores the mode. The chmod
// runs with the caller's credentials, so the kernel allows it only for the
// owner (or CAP_FOWNER), who could grant themselves write anyway: no new
// right, and group/other bits never change.
func openForDeferredWrite(ctx context.Context, fs vfs.FileSystem, path string, want vfs.FileID, fctx *fuse.Caller) (vfs.File, syscall.Errno) {
	file, st := fs.Open(ctx, path, syscall.O_WRONLY, fctx)
	if st != fuse.EACCES {
		return file, st
	}
	attr, gst := fs.GetAttr(ctx, path, fctx)
	if gst != fuse.OK || attr.Mode&syscall.S_IFMT != syscall.S_IFREG || attr.Mode&syscall.S_IWUSR != 0 {
		return nil, st // not a mode-bits refusal the owner override can lift
	}
	if want.Ino != 0 && !want.Is(attr) {
		return nil, st // another file's permissions are not touched
	}
	perm := attr.Mode &^ syscall.S_IFMT
	if _, cst := fs.SetAttr(ctx, path, &vfs.SetAttrIn{Valid: fuse.FATTR_MODE, Mode: perm | syscall.S_IWUSR}, fctx); cst != fuse.OK {
		return nil, st // not the owner
	}
	file, ost := fs.Open(ctx, path, syscall.O_WRONLY, fctx)
	if _, cst := fs.SetAttr(ctx, path, &vfs.SetAttrIn{Valid: fuse.FATTR_MODE, Mode: perm}, fctx); cst != fuse.OK {
		log.Log.Warn("wal apply: restoring mode after owner-override open failed",
			zap.String("path", path), zap.Uint32("mode", perm), zap.String("status", cst.Error()))
	}
	return file, ost
}

// walOpVolumeCaller extracts the volume and caller from the first op in a
// WalOp batch. Returns ("", nil) for an unknown/nil oneof variant.
func walOpVolumeCaller(op *proto.WalOp) (string, *proto.Caller) {
	if op == nil {
		return "", nil
	}
	switch v := op.Op.(type) {
	case *proto.WalOp_Create:
		return v.Create.GetVolume(), v.Create.GetCaller()
	case *proto.WalOp_Write:
		return v.Write.GetVolume(), v.Write.GetCaller()
	case *proto.WalOp_Release:
		return v.Release.GetVolume(), v.Release.GetCaller()
	case *proto.WalOp_Mkdir:
		return v.Mkdir.GetVolume(), v.Mkdir.GetCaller()
	case *proto.WalOp_Rmdir:
		return v.Rmdir.GetVolume(), v.Rmdir.GetCaller()
	case *proto.WalOp_Unlink:
		return v.Unlink.GetVolume(), v.Unlink.GetCaller()
	case *proto.WalOp_Rename:
		return v.Rename.GetVolume(), v.Rename.GetCaller()
	case *proto.WalOp_Symlink:
		return v.Symlink.GetVolume(), v.Symlink.GetCaller()
	case *proto.WalOp_SetAttr:
		return v.SetAttr.GetVolume(), v.SetAttr.GetCaller()
	case *proto.WalOp_SetXattr:
		return v.SetXattr.GetVolume(), v.SetXattr.GetCaller()
	case *proto.WalOp_RemoveXattr:
		return v.RemoveXattr.GetVolume(), v.RemoveXattr.GetCaller()
	default:
		return "", nil
	}
}

// arbitrateApplyOp arbitrates a WalOp's target path(s) against the delegation
// table, scoped to the stream's volume (the caller passes wmKey.Volume — the
// volume the whole Apply stream is keyed on). Rename arbitrates both
// endpoints (same as the unary handler).
func arbitrateApplyOp(ctx context.Context, arb *delegation.Arbiter, sessionID, volume string, op *proto.WalOp) proto.FsError {
	if v, ok := op.Op.(*proto.WalOp_Rename); ok {
		if st := arbitrateContention(ctx, arb, sessionID, volume, v.Rename.GetOldName()); st != proto.FsError_FS_OK {
			return st
		}
		return arbitrateContention(ctx, arb, sessionID, volume, v.Rename.GetNewName())
	}
	_, path := walOpKindPath(op)
	if path == "" {
		return proto.FsError_FS_OK // ReleaseOp marker
	}
	return arbitrateContention(ctx, arb, sessionID, volume, path)
}

// isRevokedGen reports whether gen appears in the revoked set.
// The set is expected to be small (one entry per handoff), so a linear
// scan is correct and avoids allocation for the common case (empty set).
func isRevokedGen(gen uint64, revoked []uint64) bool { return containsGen(revoked, gen) }

// containsGen reports whether gens holds gen.
func containsGen(gens []uint64, gen uint64) bool {
	for _, g := range gens {
		if g == gen {
			return true
		}
	}
	return false
}
