package service

import (
	"context"
	"math"
	gopath "path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v3/fuse"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/pkg/errors"
	"github.com/puzpuzpuz/xsync/v4"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// FileEntry is a per-session record for an open file. Volume is the volume
// the fd was opened on — fd-based RPCs must only honour the fd for that
// volume (the controller enforces the binding).
type FileEntry struct {
	File   vfs.File
	Volume string
	Fd     uint64
	// path is the file's current volume-relative path. It follows renames of
	// the file (or of a directory above it) made through the server
	// (SessionManager.RenameOpenFiles): fd-based ops key their cache-
	// invalidation events and delegation arbitration on it, and an fd write
	// after a rename must invalidate peers' view of the NEW name — keyed on the
	// open-time name, the event hit a path that no longer existed and peers
	// kept serving stale content for the renamed file.
	path atomic.Pointer[string]
	// refs guards File against the reap-vs-in-flight race: the fd table holds
	// one ref; every in-flight fd-op holds one more. File.Release() runs only
	// when the last ref drops, so a grace-expiry reap (or revocation ReapIf)
	// can no longer close the fd under a concurrent pread/pwrite.
	refs atomic.Int64
}

// Path returns the file's current volume-relative path.
func (e *FileEntry) Path() string { return *e.path.Load() }

// rename re-points the entry when oldPath — the entry's own path or a
// directory above it — moved to newPath.
func (e *FileEntry) rename(oldPath, newPath string) {
	for {
		cur := e.path.Load()
		var next string
		switch {
		case *cur == oldPath:
			next = newPath
		case strings.HasPrefix(*cur, oldPath+"/"):
			next = newPath + (*cur)[len(oldPath):]
		default:
			return
		}
		if e.path.CompareAndSwap(cur, &next) {
			return
		}
	}
}

// Acquire takes a ref for the duration of an fd-op. It fails once the entry
// is fully released (refs hit zero) — a dead entry can never be revived.
func (e *FileEntry) Acquire() bool {
	for {
		r := e.refs.Load()
		if r <= 0 {
			return false
		}
		if e.refs.CompareAndSwap(r, r+1) {
			return true
		}
	}
}

// ReleaseRef drops one ref; the last ref out closes the underlying File.
func (e *FileEntry) ReleaseRef() {
	n := e.refs.Add(-1)
	if n == 0 && e.File != nil {
		e.File.Release()
	}
	if n < 0 {
		// An unmatched ReleaseRef silently re-arms the reap race this counter
		// exists to prevent (a later legitimate release would close the file
		// under a live ref). Fail loud instead.
		panic("FileEntry: ReleaseRef without matching Acquire")
	}
}

// Session is the per-client view of server state. Each session owns its own
// fd numbering and fd table.
type Session interface {
	ID() string
	// Principal returns the authenticated principal that created this session.
	// Set once at Create time; never mutated.
	Principal() string
	// Serial returns the canonical SerialKey of the certificate the session's
	// client uses (empty for basic-auth). Used by the reaper to match a blocked
	// serial out of band.
	Serial() string
	// SetSerial records that the client now uses another certificate: it renews
	// them while the session goes on.
	SetSerial(serial string)
	// BeginListing waits for one of the session's directory listing slots; end
	// gives it back. ok=false when ctx ended first.
	BeginListing(ctx context.Context) (end func(), ok bool)
	// Done is closed when the session ends (grace expiry, revocation, shutdown).
	// Whatever outlives a single request must stop then: authorization is
	// checked when a stream opens, not while it runs.
	Done() <-chan struct{}
	// OpenStream counts a mount-lifetime stream against the session until the
	// returned func is called; ok=false when the session has too many.
	OpenStream() (closed func(), ok bool)
	// RegisterFile records an open file under a fresh fd, bound to the volume
	// it was opened on. The binding is what lets fd-based RPCs reject a
	// client-supplied volume that doesn't match the fd's volume.
	RegisterFile(volume, path string, file vfs.File) uint64
	GetFile(fd uint64) (*FileEntry, bool)
	// FilesOf returns the open files of volume that are the file id.
	FilesOf(volume string, id vfs.FileID) []*FileEntry
	ReleaseFile(fd uint64)
	// ReleaseAll releases every fd in the session, returning the number of
	// fds released. Called by the manager when the session is reaped.
	ReleaseAll() int
	// DoOnce returns the cached reply for requestID if present; otherwise it
	// calls fn, caches the successful reply, and returns it. Concurrent calls
	// with the same requestID are collapsed via singleflight so fn runs at
	// most once. Errored fns are NOT cached — the next caller re-executes.
	DoOnce(requestID string, fn func() (any, error)) (any, error)
}

// SessionManager is the per-server registry of sessions.
type SessionManager interface {
	// Create creates a new session bound to principal and the canonical cert
	// SerialKey (empty for basic-auth), returning the session id. It fails with
	// ErrTooManySessions when the principal is at its limit.
	Create(principal, serial string) (string, error)
	Get(id string) (Session, error)
	// MarkDisconnected starts the grace-period reap timer for the given
	// session. Idempotent: calling twice without an Attach in between is a
	// no-op.
	MarkDisconnected(id string)
	// Attach records a live Keepalive stream on the session and cancels any
	// pending reap. The returned detach func must be called when the stream
	// ends; when the LAST attached stream detaches, the grace reaper is armed.
	// A reaper that fires while a stream is attached is a no-op, so a stale
	// stream's late close can never reap a session a newer stream is keeping
	// alive. ok=false if the session is unknown.
	Attach(id string) (detach func(), ok bool)
	// ReapIf releases all fds of, and removes, every session for which pred
	// returns true; returns the count reaped. Called by the ops reload path to
	// evict revoked principals/serials without a restart. pred receives the
	// session's principal and cert SerialKey.
	ReapIf(pred func(principal, serial string) bool) int
	// ReleaseFilesIf closes every open file for which pred returns true, and
	// returns how many. The reload path calls it when a principal loses a volume
	// but keeps the session: an open file is not checked again otherwise.
	ReleaseFilesIf(pred func(principal, volume string) bool) int
	// RenameOpenFiles re-points every open fd (of any session) on volume
	// whose path is oldPath or lies beneath it, after a successful rename of
	// oldPath to newPath.
	RenameOpenFiles(volume, oldPath, newPath string)
	// BeginShutdown marks the server as shutting down: from now on a reaped
	// session (a grace reaper firing because a client detached during the
	// drain) is released WITHOUT the OnReap client-gone hook. Call it before
	// draining gRPC, then Stop.
	BeginShutdown()
	// Stop cancels any in-flight grace timers and forcibly releases all fds.
	// Called on server shutdown; implies BeginShutdown.
	Stop(ctx context.Context) error
}

// SessionMetrics is a thin hook for the session layer to report its
// active-session count and per-volume open-fd gauge to a metrics sink.
// Defined here so the service package stays decoupled from the metrics
// package. The open-files accounting lives HERE (RegisterFile/ReleaseFile/
// ReleaseAll) rather than in the RPC handlers so that session reaps — grace
// expiry, revocation reload, shutdown — decrement the gauge too, and so a
// retried Release (fd already gone) cannot double-decrement.
type SessionMetrics interface {
	SessionsActiveInc()
	SessionsActiveDec()
	// SessionsReapedInc counts a reaped session by reason (grace_expired,
	// revoked, shutdown) so the reap rate is observable per cause.
	SessionsReapedInc(reason string)
	OpenFilesInc(volume string)
	OpenFilesDec(volume string)
}

type noopSessionMetrics struct{}

func (noopSessionMetrics) SessionsActiveInc()       {}
func (noopSessionMetrics) SessionsActiveDec()       {}
func (noopSessionMetrics) SessionsReapedInc(string) {}
func (noopSessionMetrics) OpenFilesInc(string)      {}
func (noopSessionMetrics) OpenFilesDec(string)      {}

type SessionManagerOptions struct {
	GracePeriod time.Duration
	// IdempotencyCacheSize is the per-session LRU capacity for request-id
	// deduplication. 0 uses DefaultIdempotencyCacheSize.
	IdempotencyCacheSize int
	// Metrics is an optional sink for the active-session gauge. Nil
	// substitutes a no-op implementation.
	Metrics SessionMetrics
	// OnReap, if set, is called with the session id whenever a session is
	// removed because its CLIENT is gone (grace expiry, revocation ReapIf)
	// AFTER its fds are released. Used to drop the session's write-delegations
	// (revoking their gens) so a dead holder does not orphan a subtree. NOT
	// called by Stop: a server shutdown is not client death — revoking there
	// fenced every client's pending write-cached ops (ESTALE → discarded) when
	// it reattached after the restart. Must be non-blocking / fast.
	OnReap func(sessionID string)
	// MaxOpenFiles caps the fds one session may hold open (an authenticated
	// client could otherwise Open without Release until the server process
	// hits EMFILE for EVERY client). 0 uses DefaultMaxOpenFilesPerSession.
	MaxOpenFiles int
	// MaxOpenFilesPerUser caps the fds of all sessions of one principal. 0 uses
	// half of what the process may open, so no user can take them all.
	MaxOpenFilesPerUser int
	// MaxSessionsPerUser caps the sessions of one principal. 0 uses
	// DefaultMaxSessionsPerUser.
	MaxSessionsPerUser int
}

// DefaultMaxSessionsPerUser is the per-principal session cap. A mount is one
// session, plus one for up to the grace period after an unclean end.
const DefaultMaxSessionsPerUser = 256

// maxStreamsPerSession caps the mount-lifetime streams of one session. A mount
// has three; after a bad connection the old ones linger until it times out.
const maxStreamsPerSession = 64

// maxListingsPerSession caps the directory listings one session reads at a time;
// more of them wait. A listing holds an OS thread with its user's identity until
// the client has taken all of it.
const maxListingsPerSession = 32

// ErrTooManySessions is Create's error for a principal at its session limit.
var ErrTooManySessions = errors.New("too many sessions for this user")

// defaultMaxOpenFilesPerUser is half of the process's own limit.
func defaultMaxOpenFilesPerUser() int64 {
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil || lim.Cur == 0 {
		return DefaultMaxOpenFilesPerSession
	}
	return int64(min(lim.Cur, math.MaxInt32) / 2) //nolint:gosec // bounded above
}

// userUsage is what all sessions of one principal hold together.
type userUsage struct {
	sessions atomic.Int64
	files    atomic.Int64
}

// DefaultMaxOpenFilesPerSession is the per-session open-fd cap. Generous for
// one mount (the kernel's per-process soft limit is commonly 1024) while
// bounding what a single client can pin.
const DefaultMaxOpenFilesPerSession = 16384

// DefaultGracePeriod is how long the server retains a disconnected client's
// session (fds + idempotency cache) before reaping it, so a brief network drop
// can Resume the same session. Aligned with the client rpc.retry_window default.
// Cost: a dropped client's fds and POSIX locks are held for this long.
const DefaultGracePeriod = 60 * time.Second

// DefaultIdempotencyCacheSize is the per-session LRU capacity for request-id
// deduplication. With kernel writeback enabled the client keeps up to 64 WRITEs
// in flight, each retried with a stable request_id; the LRU must comfortably
// hold the in-flight + recently-completed set or an evicted entry's retry
// re-executes the write. 4096 × ~100 B cached replies ≈ 400 KiB/session,
// cheap insurance against spurious double-writes.
const DefaultIdempotencyCacheSize = 4096

type sessionImpl struct {
	id        string
	principal string                 // set once at Create; never mutated
	serial    atomic.Pointer[string] // canonical cert SerialKey; "" for basic-auth
	listings  chan struct{}          // one token per listing under way
	fdNum     atomic.Uint64
	files     *xsync.Map[uint64, *FileEntry]
	replies   *lru.Cache[string, any]
	sf        singleflight.Group
	metrics   SessionMetrics // never nil; manager injects its sink
	maxFiles  int            // per-session open-fd cap (> 0)
	user      *userUsage     // shared by all sessions of principal
	maxUser   int64          // open-fd cap across them (> 0)
	streams   atomic.Int32
	done      chan struct{} // closed by end
	// reaped is set true by whichever claim site wins the authoritative
	// sessions.LoadAndDelete (grace expiry, ReapIf, Stop) BEFORE it drains the
	// fd table. RegisterFile checks it so an in-flight handler that grabbed this
	// *sessionImpl via Get before the reap cannot re-populate the table after
	// ReleaseAll has drained it (CQ-M1).
	reaped atomic.Bool
	// attached counts live Keepalive streams (see SessionManager.Attach).
	attached atomic.Int32
}

func (s *sessionImpl) ID() string        { return s.id }
func (s *sessionImpl) Principal() string { return s.principal }
func (s *sessionImpl) Serial() string    { return *s.serial.Load() }

func (s *sessionImpl) SetSerial(serial string) { s.serial.Store(&serial) }

func (s *sessionImpl) BeginListing(ctx context.Context) (func(), bool) {
	select {
	case s.listings <- struct{}{}:
		return func() { <-s.listings }, true
	case <-ctx.Done():
		return nil, false
	}
}

func (s *sessionImpl) Done() <-chan struct{} { return s.done }

func (s *sessionImpl) OpenStream() (func(), bool) {
	if s.streams.Add(1) > maxStreamsPerSession {
		s.streams.Add(-1)
		return nil, false
	}
	return sync.OnceFunc(func() { s.streams.Add(-1) }), true
}

// end closes the door on RegisterFile and tells the session's streams. Only the
// winner of the sessions claim calls it, before it drains the fd table (CQ-M1).
func (s *sessionImpl) end() {
	s.reaped.Store(true)
	close(s.done)
}

// dropFile gives back what RegisterFile took for a table entry.
func (s *sessionImpl) dropFile(e *FileEntry) {
	e.ReleaseRef()
	s.user.files.Add(-1)
	s.metrics.OpenFilesDec(e.Volume)
}

func (s *sessionImpl) RegisterFile(volume, path string, file vfs.File) uint64 {
	// A handler can hold this *sessionImpl (via Get) while a concurrent reap
	// wins the sessions claim, sets reaped, and drains the fd table. Without a
	// guard a late RegisterFile would re-populate the drained table — leaking
	// the vfs.File and permanently inflating the open-files gauge.
	//
	// The early Load below is only a fast-path: the reaped check and the Store
	// further down are NOT atomic, so a reap can still win in between (read
	// reaped==false here, then reap sets reaped + runs ReleaseAll to completion,
	// then we Store into the drained table). So we PUBLISH-THEN-RECHECK: Store
	// the entry, then re-Load reaped; if it is now set we remove ourselves.
	// Removal races ReleaseAll's drain, but both use a per-key LoadAndDelete, so
	// exactly one of us deletes the entry — and whoever deletes it does the one
	// matching ReleaseRef + OpenFilesDec. The entry's fd has not been returned to
	// any caller yet, so no in-flight op can hold a ref; the table ref is the
	// only one, and dropping it closes the File.
	//
	// fd 0 is the sentinel for "rejected": real fds start at 1 (fdNum.Add(1)),
	// and the controller maps fd 0 to EBADF on the next fd-op (CQ-M1).
	full := s.user.files.Add(1) > s.maxUser // counted first, so that opens racing here cannot pass together
	if full || s.reaped.Load() || s.files.Size() >= s.maxFiles {
		// Reaped, or at a cap (the per-session one is approximate under
		// concurrency — it bounds the table, it is not an exact quota). The
		// controller maps fd 0 to EMFILE for a successful open.
		s.user.files.Add(-1)
		if file != nil {
			file.Release()
		}
		return 0
	}
	fd := s.fdNum.Add(1)
	entry := &FileEntry{File: file, Volume: volume, Fd: fd}
	path = gopath.Clean(path) // the client may spell it much longer
	entry.path.Store(&path)
	entry.refs.Store(1) // the fd table's own ref
	s.files.Store(fd, entry)
	s.metrics.OpenFilesInc(volume) // balanced below: the LoadAndDelete winner Decs
	if s.reaped.Load() {
		// A reap won between our fast-path Load and the Store. Undo. If we win the
		// LoadAndDelete, drop the table ref and compensate the Inc above; if
		// ReleaseAll won it, it already did the matching ReleaseRef + Dec.
		if e, ok := s.files.LoadAndDelete(fd); ok {
			s.dropFile(e)
		}
		return 0
	}
	return fd
}

func (s *sessionImpl) GetFile(fd uint64) (*FileEntry, bool) {
	return s.files.Load(fd)
}

// FilesOf asks every open file who it is, so it is only for when a name has led
// to the wrong one. Each entry is returned with a ref that the caller drops.
func (s *sessionImpl) FilesOf(volume string, id vfs.FileID) []*FileEntry {
	var found []*FileEntry
	s.files.Range(func(_ uint64, e *FileEntry) bool {
		if e.Volume != volume || e.File == nil || !e.Acquire() {
			return true
		}
		var attr fuse.Attr
		if e.File.GetAttr(&attr) == fuse.OK && id.Is(&attr) {
			found = append(found, e)
		} else {
			e.ReleaseRef()
		}
		return true
	})
	return found
}

func (s *sessionImpl) ReleaseFile(fd uint64) {
	entry, ok := s.files.LoadAndDelete(fd)
	if !ok {
		// Already released (e.g. a retried Release RPC): nothing to close and,
		// crucially, nothing to decrement — the gauge only moves on an actual
		// removal.
		return
	}
	// Drop the table's ref only — the close happens whenever the last
	// in-flight op finishes (possibly right here, if none is running). The
	// gauge therefore counts table membership, not actually-open OS fds: it
	// can decrement up to one op-duration before the real close(2).
	s.dropFile(entry)
}

func (s *sessionImpl) DoOnce(requestID string, fn func() (any, error)) (any, error) {
	if v, ok := s.replies.Get(requestID); ok {
		return v, nil
	}
	v, err, _ := s.sf.Do(requestID, func() (any, error) {
		// Double-check after the singleflight wait — another caller may have
		// completed while we queued.
		if cached, ok := s.replies.Get(requestID); ok {
			return cached, nil
		}
		out, err := fn()
		if err != nil {
			return nil, err
		}
		s.replies.Add(requestID, out)
		return out, nil
	})
	return v, err
}

// ReleaseAll releases every fd in the session, decrementing the per-volume
// open-files gauge for each one, and returns how many fds it released.
func (s *sessionImpl) ReleaseAll() int {
	released := 0
	s.files.Range(func(fd uint64, entry *FileEntry) bool {
		if e, ok := s.files.LoadAndDelete(fd); ok {
			// Same contract as ReleaseFile: drop the table ref; an in-flight op
			// holding its own ref defers the actual close until it finishes.
			s.dropFile(e)
			released++
		}
		return true
	})
	return released
}

type pendingReap struct {
	cancel context.CancelFunc
}

type sessionManagerImpl struct {
	sessions             *xsync.Map[string, *sessionImpl]
	reapers              *xsync.Map[string, *pendingReap]
	grace                time.Duration
	idempotencyCacheSize int
	metrics              SessionMetrics
	onReap               func(sessionID string)
	shuttingDown         atomic.Bool // BeginShutdown: reaps skip onReap
	wg                   sync.WaitGroup
	maxFiles             int
	users                *xsync.Map[string, *userUsage] // as many entries as there are users
	maxFilesPerUser      int64
	maxSessionsPerUser   int64
}

func NewSessionManager(opts SessionManagerOptions) SessionManager {
	grace := opts.GracePeriod
	if grace == 0 {
		grace = DefaultGracePeriod
	}
	cacheSize := opts.IdempotencyCacheSize
	if cacheSize <= 0 {
		cacheSize = DefaultIdempotencyCacheSize
	}
	m := opts.Metrics
	if m == nil {
		m = noopSessionMetrics{}
	}
	maxFiles := opts.MaxOpenFiles
	if maxFiles <= 0 {
		maxFiles = DefaultMaxOpenFilesPerSession
	}
	maxFilesPerUser := int64(opts.MaxOpenFilesPerUser)
	if maxFilesPerUser <= 0 {
		maxFilesPerUser = defaultMaxOpenFilesPerUser()
	}
	maxSessions := int64(opts.MaxSessionsPerUser)
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessionsPerUser
	}
	return &sessionManagerImpl{
		maxFiles:             maxFiles,
		users:                xsync.NewMap[string, *userUsage](),
		maxFilesPerUser:      maxFilesPerUser,
		maxSessionsPerUser:   maxSessions,
		sessions:             xsync.NewMap[string, *sessionImpl](),
		reapers:              xsync.NewMap[string, *pendingReap](),
		grace:                grace,
		idempotencyCacheSize: cacheSize,
		metrics:              m,
		onReap:               opts.OnReap,
	}
}

func (m *sessionManagerImpl) Create(principal, serial string) (string, error) {
	id := uuid.NewString()
	user, _ := m.users.LoadOrStore(principal, &userUsage{})
	if user.sessions.Add(1) > m.maxSessionsPerUser {
		user.sessions.Add(-1)
		return "", ErrTooManySessions
	}
	replies, err := lru.New[string, any](m.idempotencyCacheSize)
	if err != nil {
		user.sessions.Add(-1)
		return "", errors.Wrap(err, "create idempotency cache")
	}
	sess := &sessionImpl{
		id:        id,
		principal: principal,
		listings:  make(chan struct{}, maxListingsPerSession),
		files:     xsync.NewMap[uint64, *FileEntry](),
		replies:   replies,
		metrics:   m.metrics,
		maxFiles:  m.maxFiles,
		user:      user,
		maxUser:   m.maxFilesPerUser,
		done:      make(chan struct{}),
	}
	sess.SetSerial(serial)
	m.sessions.Store(id, sess)
	m.metrics.SessionsActiveInc()
	// Arm the grace reaper immediately: a session is only kept alive by an
	// attached Keepalive stream. A client that dies right after Create never
	// opens one.
	m.MarkDisconnected(id)
	return id, nil
}

func (m *sessionManagerImpl) Get(id string) (Session, error) {
	sess, ok := m.sessions.Load(id)
	if !ok {
		// Fingerprint, never the raw id — session ids are bearer tokens and this
		// error can propagate into logs and gRPC error strings.
		return nil, errors.Errorf("session not found: %s", common.FingerprintID(id))
	}
	return sess, nil
}

func (m *sessionManagerImpl) Attach(id string) (func(), bool) {
	sess, ok := m.sessions.Load(id)
	if !ok {
		return nil, false
	}
	sess.attached.Add(1)
	if reaper, ok := m.reapers.LoadAndDelete(id); ok {
		reaper.cancel()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if sess.attached.Add(-1) == 0 {
				m.MarkDisconnected(id)
			}
		})
	}, true
}

func (m *sessionManagerImpl) MarkDisconnected(id string) {
	sess, ok := m.sessions.Load(id)
	if !ok {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	reaper := &pendingReap{cancel: cancel}
	if _, loaded := m.reapers.LoadOrStore(id, reaper); loaded {
		// Another caller already scheduled a reap for this session — drop
		// ours on the floor.
		cancel()
		return
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		timer := time.NewTimer(m.grace)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			// Only proceed if our reaper entry is still present. If Attach
			// raced and won the LoadAndDelete, abort without touching the
			// session.
			if _, ok := m.reapers.LoadAndDelete(sess.id); !ok {
				return
			}
			if sess.attached.Load() > 0 {
				// A Keepalive stream (re)attached after this reaper was armed
				// (e.g. a stale stream's close raced a new stream's attach).
				return
			}
			// The sessions LoadAndDelete is the single authoritative release
			// token: only the winner releases the fds. Without this guard a
			// concurrent ReapIf (which also claims via sessions) could
			// double-ReleaseAll the same session and double-close its fds.
			if _, ok := m.sessions.LoadAndDelete(sess.id); ok {
				sess.end()
				m.reap(sess, "grace_expired")
			}
		}
	}()
}

func (m *sessionManagerImpl) ReapIf(pred func(principal, serial string) bool) int {
	reaped := 0
	m.sessions.Range(func(id string, sess *sessionImpl) bool {
		if !pred(sess.principal, sess.Serial()) {
			return true
		}
		if _, ok := m.sessions.LoadAndDelete(id); ok {
			// Cancel any pending grace-reaper for this session so its goroutine
			// doesn't linger (up to GracePeriod) holding the WaitGroup and
			// delaying Stop. Safe: the grace goroutine no-ops once we've won the
			// sessions claim above.
			if r, had := m.reapers.LoadAndDelete(id); had {
				r.cancel()
			}
			sess.end()
			m.reap(sess, "revoked")
			reaped++
		}
		return true
	})
	return reaped
}

func (m *sessionManagerImpl) ReleaseFilesIf(pred func(principal, volume string) bool) int {
	released := 0
	m.sessions.Range(func(_ string, sess *sessionImpl) bool {
		sess.files.Range(func(fd uint64, e *FileEntry) bool {
			if pred(sess.principal, e.Volume) {
				sess.ReleaseFile(fd)
				released++
			}
			return true
		})
		return true
	})
	return released
}

func (m *sessionManagerImpl) Stop(ctx context.Context) error {
	m.BeginShutdown()
	// Cancel all pending reapers — claim each to prevent the goroutine
	// from doing its own delete.
	m.reapers.Range(func(id string, r *pendingReap) bool {
		if _, ok := m.reapers.LoadAndDelete(id); ok {
			r.cancel()
		}
		return true
	})

	// Wait for reap goroutines to exit, honouring ctx.
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		// Caller's deadline elapsed; proceed to release anyway.
	}

	// Claim each remaining session before releasing.
	m.sessions.Range(func(id string, sess *sessionImpl) bool {
		if _, ok := m.sessions.LoadAndDelete(id); ok {
			sess.end()
			m.release(sess, "shutdown")
		}
		return true
	})
	return nil
}

// reap finalizes a claimed session: bumps the gauge, releases all fds, and
// emits the one log line that makes a reap — a consequential, normal
// lifecycle event under the grace-period model — visible to operators.
// Callers must have already won the sessions.LoadAndDelete claim.
func (m *sessionManagerImpl) reap(sess *sessionImpl, reason string) {
	m.release(sess, reason)
	if m.onReap != nil && !m.shuttingDown.Load() {
		m.onReap(sess.id)
	}
}

func (m *sessionManagerImpl) RenameOpenFiles(volume, oldPath, newPath string) {
	m.sessions.Range(func(_ string, sess *sessionImpl) bool {
		sess.files.Range(func(_ uint64, e *FileEntry) bool {
			if e.Volume == volume {
				e.rename(oldPath, newPath)
			}
			return true
		})
		return true
	})
}

func (m *sessionManagerImpl) BeginShutdown() { m.shuttingDown.Store(true) }

// release is reap without the client-gone hook (shutdown).
func (m *sessionManagerImpl) release(sess *sessionImpl, reason string) {
	m.metrics.SessionsActiveDec()
	m.metrics.SessionsReapedInc(reason)
	released := sess.ReleaseAll()
	sess.user.sessions.Add(-1)
	log.Log.Info("session reaped",
		zap.String("session_fp", common.FingerprintID(sess.id)),
		zap.String("principal", sess.principal),
		zap.Int("fds_released", released),
		zap.String("reason", reason))
}
