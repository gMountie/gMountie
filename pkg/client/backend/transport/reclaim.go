package transport

import (
	"context"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	fserr "go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// session is a session and the boot epoch of the server process it belongs to.
type session struct{ id, epoch string }

// currentSession reads both as one. A file belongs to the session that the
// request named which opened it, so read it before the request is sent: by the
// time the reply is here, there can be another one, whose fds have the same
// numbers.
func currentSession(c grpcclient.Client) session {
	for {
		s := session{id: c.SessionID(), epoch: c.BootEpoch()}
		if c.SessionID() == s.id {
			return s
		}
	}
}

// reclaimIfStale reopens this handle's server-side fd when the server has
// restarted (boot epoch changed). It gates reclaim on the server's boot epoch
// to distinguish two very different scenarios that both cause a session-id
// change:
//
//   - Server RESTART: the server process died and came back. Its boot epoch is
//     NEW. While it was down no client could write, so the file is exactly as
//     last left — reopening the fd by path is safe. Reclaim.
//
//   - Same-process REAP: the same server process reaped our idle session (we
//     were disconnected past the grace period). Its boot epoch is UNCHANGED.
//     Other clients may have changed the file and taken its locks while we were
//     gone, so a handle that writes or has held a lock fails with ESTALE (a
//     stale handle, not ENOENT). One that only reads is reopened if the name
//     still leads to the same file: a film goes on after the laptop slept.
//
// Safe to call on every fd-op attempt: a fresh handle is a cheap compare-and-
// return. reopenMu serializes concurrent callers so the fd is reopened once;
// each re-checks the predicate under the lock. On success a fresh fdState with
// the new fd, session id, and epoch is atomically swapped in via h.state.
func (h *grpcFileHandle) reclaimIfStale(ctx context.Context) error {
	cur := h.state.Load()
	if cur.sessionID == h.client.SessionID() {
		return nil // fresh: same session, nothing to do
	}
	now := currentSession(h.client)
	// Session changed (Resume failed → Create). Restart or same-process reap?
	if now.epoch == cur.epoch {
		// Same server process reaped our idle session. The server-side fd is
		// dead and the file may have been mutated by another client while we
		// were gone, so we must NOT silently reopen. Fail the fd-op cleanly
		// with ESTALE ("stale file handle") — the honest errno for a dead fd,
		// and never ENOENT (the file exists; it's our handle that's gone).
		// This preserves the "fail cleanly past grace" contract.
		if !h.onlyReads(cur) {
			return errFromStatus(proto.FsError_FS_ESTALE)
		}
	}
	// The path of a detached handle may name nothing or a different file:
	// reopening it could silently swap another file into this fd, unless the
	// server can tell which file is meant.
	if h.gone.Load() || h.path.Detached() && (cur.id.Ino == 0 || cur.id.Gen == 0) {
		return errFromStatus(proto.FsError_FS_ESTALE)
	}
	// Boot epoch changed → the server process restarted. While it was down no
	// client could write, so reopening is as safe as the original open. The path
	// is where the server looks first.
	h.reopenMu.Lock()
	defer h.reopenMu.Unlock()
	cur = h.state.Load()
	now = currentSession(h.client)
	live, liveEpoch := now.id, now.epoch
	if cur.sessionID == live {
		return nil // a racing caller already reclaimed
	}
	if liveEpoch == cur.epoch && !h.onlyReads(cur) {
		return errFromStatus(proto.FsError_FS_ESTALE) // became a reap under the lock; fail clean
	}
	reply, err := h.client.File().Open(ctx, &proto.OpenRequest{
		Volume:     h.volume,
		Caller:     h.reopenCaller,
		Path:       h.path.Get(),
		Flags:      h.reopenFlags,
		SessionId:  live,
		RequestId:  uuid.NewString(),
		Ino:        cur.id.Ino,
		Generation: cur.id.Gen,
	}, grpc.WaitForReady(true))
	if err != nil {
		if isUnanswered(err) {
			return err // the server went away again: the op may retry
		}
		return errFromStatus(statusFromRPCError(err))
	}
	if reply.Status != proto.FsError_FS_OK {
		if reply.Status == proto.FsError_FS_ESTALE {
			h.gone.Store(true) // the server looked for it; don't make it search again
		}
		return errFromStatus(reply.Status)
	}
	id := openedID(reply)
	if known := cur.id.Ino != 0 && id.Ino != 0; known && id != cur.id || !known && liveEpoch == cur.epoch {
		// Another client replaced the file before we got here (or, after a
		// reap, may have).
		h.releaseFd(reply.Fd, live)
		return errFromStatus(proto.FsError_FS_ESTALE)
	}
	if reply.Path != "" && reply.Path != h.path.Get() {
		h.path.RelocateDetached(reply.Path)
	}
	log.Log.Info("reopened file handle in a new session",
		zap.String("path", h.path.Get()),
		zap.Uint64("old_fd", cur.fd), zap.Uint64("new_fd", reply.Fd))
	h.state.Store(&fdState{fd: reply.Fd, sessionID: live, epoch: liveEpoch, id: id})
	return nil
}

// onlyReads: nothing was written or locked through this handle, and the file it
// was opened on is known.
func (h *grpcFileHandle) onlyReads(st *fdState) bool {
	return h.reopenFlags&syscall.O_ACCMODE == syscall.O_RDONLY && !h.locked.Load() && st.id.Ino != 0
}

// releaseFd gives back a server fd the handle does not keep.
func (h *grpcFileHandle) releaseFd(fd uint64, sessionID string) {
	ctx, cancel := context.WithTimeout(h.client.Lifetime(), h.ioTimeout)
	go func() {
		defer cancel()
		_, _ = h.fileClient.Release(ctx, &proto.ReleaseRequest{
			Volume: h.volume, Fd: fd, SessionId: sessionID,
		})
	}()
}

// reclaimError wraps a proto.FsError from a failed reclaim as a non-retryable
// error so retryOp short-circuits and the status reaches userspace unchanged.
type reclaimError struct{ st proto.FsError }

// Error renders the host errno's human-readable string ("stale file handle")
// rather than the bare enum name ("FS_ESTALE"), so logs stay readable.
func (e reclaimError) Error() string { return "reclaim failed: " + fserr.ToErrno(e.st).Error() }

func errFromStatus(st proto.FsError) error { return reclaimError{st} }

// sanitizeReopenFlags returns the open flags to use when REOPENING an
// already-open file during reclaim. The file already exists and already holds
// the application's data, so creation/exclusivity/truncation flags must be
// stripped: O_TRUNC would discard the bytes the app has been writing, and
// O_EXCL would fail because the path now exists. The access mode and O_APPEND
// are preserved so reads/writes keep the same semantics.
func sanitizeReopenFlags(flags uint32) uint32 {
	const strip = uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_TRUNC)
	return flags &^ strip
}

// openedID is the file an Open reply is about.
func openedID(r *proto.OpenReply) backend.FileID {
	return backend.FileID{Ino: r.GetIno(), Gen: r.GetGeneration()}
}
