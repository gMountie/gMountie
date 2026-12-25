package mount

import (
	"context"
	"sync"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/client/backend/identity"
	"go.gmountie.dev/gmountie/pkg/client/backend/observer"
	"go.gmountie.dev/gmountie/pkg/client/backend/transport"
	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	"go.gmountie.dev/gmountie/pkg/client/config"
	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/client/metrics"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"github.com/puzpuzpuz/xsync/v4"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mappingModeSquash is the WhoAmI mapping_mode value (matching the server's
// config.MappingModeSquash) for which the kernel may enforce permissions locally
// via default_permissions instead of forwarding an Access RPC per check.
const mappingModeSquash = "squash"

// walFlushInterval is the period for the background WAL interval flusher.
// It controls how often pending (delegated) writes are streamed to the server
// when no explicit Fsync or recall-flush has triggered an earlier flush.
const walFlushInterval = 30 * time.Second

// Group-commit batch bounds (see wal.BboltLog.SetGroupCommit).
const (
	walGroupCommitOps   = 256
	walGroupCommitBytes = 4 << 20
)

// SingleVolumeMounter is the interface for the mounter that supports a single volume
type SingleVolumeMounter interface {
	Mount(volumeName, path string) error
	// Wait blocks until the named volume's FUSE server exits — whether from
	// our own Unmount or an out-of-band detach (a direct `fusermount -u`) —
	// then releases that volume's client-side state. It lets a foreground
	// mount notice an external unmount and exit instead of blocking forever.
	Wait(volume string)
	// WALStats reports the named volume's write-cache state (false when write
	// caching is off for it).
	WALStats(volume string) (wal.Stats, bool)
	Mounter
}

// SingleVolumeMounterImpl is a service that mounts volumes
type SingleVolumeMounterImpl struct {
	client grpcclient.Client
	fuse   *config.FUSEConfig
	cache  config.CacheConfig
	// wal gates the WAL/delegation feature. Defaults to disabled; the
	// WAL machinery is only built when both the cache and wal.Enabled are on.
	wal config.WALConfig
	// rawIDs disables WhoAmI-based UID/GID rewriting when true.
	rawIDs bool
	mounts *xsync.Map[string, mountHandle]
	// mountPaths tracks the local mountpoint per volume so Unmount
	// can request a lazy fusermount3 -uz fallback if the regular
	// unmount keeps failing with EBUSY.
	mountPaths *xsync.Map[string, string]
	persists   *xsync.Map[string, *persist.Persist]
	backends   *xsync.Map[string, backend.FileSystemBackend]
	// releases holds one release state per mounted volume: releaseVolume can
	// be reached from two goroutines at unmount (Unmount, and the Wait
	// goroutine woken by the FUSE detach); whichever runs second must WAIT for
	// the first's Close (the final write-cache flush) and get its result —
	// it used to return success at once, the CLI then closed its gRPC client
	// and exited mid-flush, and the deferred writes were left behind (found
	// dogfooding: the tail of a tar extract missing on the server).
	releases *xsync.Map[string, *releaseState]
	// coords holds each write-caching volume's WAL coordinator (for WALStats).
	coords *xsync.Map[string, *wal.Coordinator]
}

// releaseState makes one volume's release happen once; every caller waits
// for it and gets its error.
type releaseState struct {
	once sync.Once
	done chan struct{}
	err  error
}

// NewSingleVolumeMounter creates a new SingleVolumeMounterImpl. Use ONE
// client per mounter: delegation recalls are delivered per session with the
// volume implicit (RecallMsg carries only the root), so sharing a client —
// and therefore a session and its Recall stream — across mounters of
// different volumes would route one volume's recalls to another mount's
// recall loop. fuseCfg
// must be non-nil; the client config layer guarantees this by treating
// FUSE as a required block with defaults. cacheCfg is consumed by value
// and only applied when cacheCfg.Enabled is true. walCfg gates the
// WAL/delegation feature; it is only honoured when the cache is also
// enabled (WAL rides on the cache). rawIDs disables WhoAmI-based UID/GID
// rewriting (pass true for backup/admin use-cases that need to preserve
// server-side ownership as-is).
func NewSingleVolumeMounter(client grpcclient.Client, fuseCfg *config.FUSEConfig, cacheCfg config.CacheConfig, walCfg config.WALConfig, rawIDs bool) SingleVolumeMounter {
	return &SingleVolumeMounterImpl{
		client:     client,
		fuse:       fuseCfg,
		cache:      cacheCfg,
		wal:        walCfg,
		rawIDs:     rawIDs,
		mounts:     xsync.NewMap[string, mountHandle](),
		mountPaths: xsync.NewMap[string, string](),
		persists:   xsync.NewMap[string, *persist.Persist](),
		backends:   xsync.NewMap[string, backend.FileSystemBackend](),
		releases:   xsync.NewMap[string, *releaseState](),
		coords:     xsync.NewMap[string, *wal.Coordinator](),
	}
}

// identityFromProto converts a proto.Identity wire message to the
// identity.Identity type used by IDRewriter. Returns nil when p is nil, which
// makes NewIDRewriter produce a nil (no-op) rewriter.
func identityFromProto(p *proto.Identity) *identity.Identity {
	if p == nil {
		return nil
	}
	return &identity.Identity{Uid: p.Uid, Gid: p.PrimaryGid, Gids: p.Gids}
}

// lazyInvalidator is a forward-reference adapter that breaks the
// Manager↔cache construction cycle. The Manager is constructed first
// (with a lazyInvalidator as its CacheInvalidator), the cache is built
// next (using the Manager as the oracle), and then the lazyInvalidator's
// target is set to the concrete *cachedBackend. After set() is called,
// all OnRecall-driven InvalidateSubtree calls reach the real cache.
type lazyInvalidator struct {
	mu     sync.RWMutex
	target delegation.CacheInvalidator
}

func (l *lazyInvalidator) InvalidateSubtree(p string) {
	l.mu.RLock()
	t := l.target
	l.mu.RUnlock()
	if t != nil {
		t.InvalidateSubtree(p)
	}
}

func (l *lazyInvalidator) set(t delegation.CacheInvalidator) {
	l.mu.Lock()
	l.target = t
	l.mu.Unlock()
}

// Mount mounts a volume
func (m *SingleVolumeMounterImpl) Mount(volume, mountPath string) (err error) {
	// The name may come from the server, and it becomes part of a local path.
	if err := commonconfig.ValidateVolumeName(volume); err != nil {
		return err
	}
	cacheRoot := CacheRoot(m.cache.Path, m.client.GetEndpoint(), volume)
	// Check if the volume is already mounted
	if m.IsVolumeMounted(volume) {
		return errors.Errorf("volume %s is already mounted", volume)
	}

	// Roll back partial state on any failure below. The persist and backend
	// are stored into the maps BEFORE gofs.Mount runs; without this rollback a
	// failed mount would leak them for the process lifetime — including the
	// cache flock, which makes every retry of the same volume in-process fail
	// with ErrCacheLocked. Matters for the importable pkg/... library
	// use-case, where the process outlives a failed mount.
	defer func() {
		if err != nil {
			_ = m.releaseVolume(volume) // failure rollback: the mount error is what matters
		}
	}()

	params, rewriter, err := negotiateMountParams(m.client, m.fuse, m.rawIDs, volume)
	if err != nil {
		return err
	}

	backendOpts := []transport.BackendOption{
		transport.WithPlusListings(m.cache.Enabled),
		transport.WithXattrListings(m.cache.Enabled),
	}
	var layers []backendLayer
	// remoteSrc is the cache layer (when composed), so the FUSE adapter can be
	// told about remote changes after the mount is up.
	var remoteSrc backend.RemoteChangeSource
	var writes *writeCache // needs the cache
	if m.cache.Enabled {
		backendOpts = append(backendOpts, transport.WithoutReadahead())
		// This takes the lock on the volume's folder, so it comes first.
		p, err := m.openPersist(volume, cacheRoot)
		if err != nil {
			return err
		}
		inv := &lazyInvalidator{}
		var oracle cache.DelegationOracle // a nil *Manager in it would not be nil
		if m.wal.Enabled {
			if writes, err = m.newWriteCache(volume, cacheRoot, params, inv); err != nil {
				return err
			}
			oracle = writes.grants
			backendOpts = append(backendOpts, writes.transportOptions()...)
			layers = append(layers, writes.layers()...)
		}
		layers = append(layers, backendLayer{pos: posCache, build: func(inner backend.FileSystemBackend) backend.FileSystemBackend {
			cb := cache.NewCachedBackend(inner, cache.ConfigFromClient(m.cache), p, m.client.Fs(), volume, m.recorder(), oracle)
			if rs, ok := cb.(backend.RemoteChangeSource); ok {
				remoteSrc = rs
			}
			if ci, ok := cb.(delegation.CacheInvalidator); ok {
				inv.set(ci)
			} else {
				log.Log.Error("cache backend does not implement CacheInvalidator; delegation recalls will not invalidate the cache")
			}
			return cb
		}})
	}
	if rec := m.client.Metrics(); rec != nil {
		layers = append(layers, backendLayer{pos: posObserver, build: func(inner backend.FileSystemBackend) backend.FileSystemBackend {
			return observer.NewMetricsLayer(inner, rec)
		}})
	}
	// The identity layer is OUTERMOST: it rewrites server↔local uid/gid so the
	// FUSE adapters see local display ids while the cache (and its Subscribe
	// invalidation stream) keeps storing server ids. There is no rewriter with
	// raw_ids or without a WhoAmI identity.
	if rewriter != nil {
		layers = append(layers, backendLayer{pos: posIdentity, build: func(inner backend.FileSystemBackend) backend.FileSystemBackend {
			return identity.NewLayer(inner, rewriter)
		}})
	}

	transportBackend := transport.NewBackendClient(m.client, volume, backendOpts...)
	composed := composeBackend(transportBackend, layers)
	m.backends.Store(volume, composed)
	m.releases.Store(volume, &releaseState{done: make(chan struct{})})

	// Say who we are before the kernel's first request: see greet.
	var greeting *recallStream
	if writes != nil {
		recallCtx, cancel := context.WithCancel(context.Background())
		writes.grants.SetCancel(cancel) // a failed mount's rollback closes the manager
		greeting = m.greet(recallCtx, writes.grants, volume, m.client.MetaTimeout())
	}

	handle, err := establishMount(mountPath, volume, m.client.GetEndpoint(), composed, m.fuse, params.MaxWriteBytes, params.DefaultPermissions)
	if err != nil {
		return err
	}
	if remoteSrc != nil {
		// Push events must also invalidate the KERNEL caches (dentries cached
		// for entry_timeout), not just the client cache — see
		// gofuse.KernelNotifier. A mount handle without kernel notification
		// doesn't offer one.
		if kn, ok := handle.(interface {
			kernelNotifier() backend.RemoteChangeListener
		}); ok {
			remoteSrc.SetRemoteChangeListener(kn.kernelNotifier())
		}
	}
	m.mounts.Store(volume, handle)
	m.mountPaths.Store(volume, mountPath)
	if rewriter != nil {
		warnIfReadOnly(transportBackend, volume, m.client.MetaTimeout())
	}
	if writes != nil {
		if m.coords != nil {
			m.coords.Store(volume, writes.coord)
		}
		writes.start()
		go m.runRecallLoop(greeting.ctx, writes.grants, volume, greeting)
	}
	return nil
}

// openPersist opens the disk tier of the volume's cache; releaseVolume closes it.
func (m *SingleVolumeMounterImpl) openPersist(volume, root string) (*persist.Persist, error) {
	var gc persist.GCMetrics
	if cm := m.client.Metrics(); cm != nil {
		gc = persistGCMetrics{cm}
	}
	p, err := persist.Open(persist.Options{Root: root, DiskMaxBytes: int64(m.cache.DiskMaxBytes), Metrics: gc})
	if err != nil {
		return nil, errors.Wrap(err, "open cache persist")
	}
	m.persists.Store(volume, p)
	return p, nil
}

// recorder is nil without metrics: a nil *Metrics in the interface would not be.
func (m *SingleVolumeMounterImpl) recorder() metrics.Recorder {
	if cm := m.client.Metrics(); cm != nil {
		return cm
	}
	return nil
}

// recallMaxBackoff caps the Recall-stream reopen backoff (well under the
// server's reclaim_wait, default 30s).
const recallMaxBackoff = 5 * time.Second

// recallStream is an open Recall stream whose hello has been sent.
type recallStream struct {
	// ctx is the lifetime of the mount's recall loop, not of this one stream.
	ctx    context.Context
	stream proto.RpcFs_RecallClient // nil when it could not be opened
	// asked: the grants the hello asked about. The reply only judges those; a
	// grant received after the hello is not in the reply's snapshot and must
	// not be dropped as fenced (see Manager.Confirm).
	asked []uint64
	// early holds messages that arrived while greet waited for the hello reply.
	early []*proto.RecallMsg
}

func (r *recallStream) recv() (*proto.RecallMsg, error) {
	if len(r.early) > 0 {
		msg := r.early[0]
		r.early = r.early[1:]
		return msg, nil
	}
	return r.stream.Recv()
}

// openRecallStream opens the stream and says hello: it names the WAL identity
// behind this session, so the server re-binds this client's grants (dormant
// after a reconnect or a server restart) to the current session.
func (m *SingleVolumeMounterImpl) openRecallStream(ctx context.Context, mgr *delegation.Manager, volume string) (*recallStream, error) {
	stream, err := m.client.Fs().Recall(ctx, waitForReady())
	if err != nil {
		return nil, err
	}
	rs := &recallStream{ctx: ctx, stream: stream}
	if ep := mgr.WalEpoch(); ep != "" {
		rs.asked = mgr.HeldGens()
		_ = stream.Send(&proto.RecallAck{RecallId: 0, Volume: volume, WalEpoch: ep})
	}
	return rs, nil
}

// greet opens the mount's first Recall stream and waits until the server has
// answered its hello. This has to happen before the mount's first request.
//
// After a crash the server still holds this client's grant for its old session.
// A request from the new session, before the hello, is a stranger's request to
// the server: it waits reclaim_wait for the holder to come back, and then fences
// it. The mount hung for half a minute and then lost the writes that the crash
// had left in the log, although nobody else used the volume.
//
// Best effort: without an answer in time (server unreachable, or write caching
// off) the mount goes on, and the recall loop reopens the stream.
func (m *SingleVolumeMounterImpl) greet(ctx context.Context, mgr *delegation.Manager, volume string, timeout time.Duration) *recallStream {
	type result struct {
		rs  *recallStream
		err error
	}
	streamCtx, stop := context.WithCancel(ctx)
	greeted := false
	defer func() {
		if !greeted {
			stop() // else the stream lives on, until ctx ends
		}
	}()
	answered := make(chan result, 1)
	go func() {
		rs, err := m.openRecallStream(streamCtx, mgr, volume)
		for err == nil && mgr.WalEpoch() != "" {
			var msg *proto.RecallMsg
			if msg, err = rs.stream.Recv(); err != nil {
				break
			}
			rs.early = append(rs.early, msg) // the loop handles it, the reply included
			if msg.GetHelloReply() {
				break
			}
		}
		answered <- result{rs, err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-answered:
		if res.err == nil {
			greeted = true
			res.rs.ctx = ctx
			return res.rs
		}
		if status.Code(res.err) != codes.FailedPrecondition {
			log.Log.Warn("could not reclaim this client's write-cache grants before mounting; retrying in the background",
				zap.String("volume", volume), zap.Error(res.err))
		}
	case <-timer.C:
		log.Log.Warn("the server did not confirm this client's write-cache grants in time; retrying in the background",
			zap.String("volume", volume))
	}
	return &recallStream{ctx: ctx}
}

// runRecallLoop is the blocking body of the recall goroutine: it drains the
// server-pushed Recall stream, starting with the one greet opened (first; nil
// or without a stream = open one). It is a method of its own so tests can drive
// it directly (same package, no FUSE required). It reconnects with exponential
// backoff and exits when ctx is cancelled, which delMgr.Close() does on unmount.
// The reconnect loop is modelled on pkg/client/backend/cache/subscriber.go.
func (m *SingleVolumeMounterImpl) runRecallLoop(ctx context.Context, mgr *delegation.Manager, volume string, first *recallStream) {
	backoff := time.Second
	writeCachingOffLogged := false
	for ctx.Err() == nil {
		rs, err := first, error(nil)
		first = nil
		if rs == nil || rs.stream == nil {
			rs, err = m.openRecallStream(ctx, mgr, volume)
		}
		if err == nil {
			// Reset backoff on a successful stream open so that after a
			// server restart the goroutine doesn't stay pinned at the max.
			backoff = time.Second
			stream := rs.stream
			for {
				msg, rerr := rs.recv()
				if rerr != nil {
					if status.Code(rerr) == codes.FailedPrecondition {
						// The server runs with server.delegation.policy=off: it
						// issues no grants, so the WAL writes through. Keep
						// retrying at the capped backoff (the server may be
						// reconfigured and restarted) but say so only once.
						m.setWriteCachingOff(volume, true)
						if !writeCachingOffLogged {
							log.Log.Info("server has write caching disabled; WAL will write through",
								zap.String("volume", volume))
							writeCachingOffLogged = true
						}
						backoff = 30 * time.Second
					}
					break
				}
				m.setWriteCachingOff(volume, false)
				if msg.GetHelloReply() {
					// The server's answer to our hello: drop any grant it fenced
					// while we were away (else our cache trusts it and new ops are
					// deferred under a dead gen until a flush fails).
					mgr.Confirm(rs.asked, msg.GetHeldGens(), msg.GetDeadGens())
					continue
				}
				if err := mgr.OnRecall(ctx, msg.GetRoot(), msg.GetDeadGens()...); err != nil {
					// WAL flush failed: the handoff is aborted fail-closed. Send an
					// explicit abort ack so the server fails the handoff NOW instead
					// of burning the recall timeout while the contender blocks. The
					// grant is retained (OnRecall didn't drop it) and the ops remain
					// in the WAL for retry.
					//
					// fserr fidelity: a TRANSIENT halt (wal.ErrTransientHalt — the
					// server refused the tail on contention, tail retained) is
					// retryable, so report FS_EAGAIN; anything else is FS_EIO.
					fserr := proto.FsError_FS_EIO
					if errors.Is(err, wal.ErrTransientHalt) {
						fserr = proto.FsError_FS_EAGAIN
					}
					log.Log.Error("recall flush failed; sending abort ack",
						zap.String("volume", volume),
						zap.String("root", msg.GetRoot()),
						zap.String("fserr", fserr.String()),
						zap.Error(err),
					)
					_ = stream.Send(&proto.RecallAck{RecallId: msg.GetRecallId(), Done: false, Fserr: fserr})
					continue
				}
				_ = stream.Send(&proto.RecallAck{RecallId: msg.GetRecallId(), Done: true})
			}
		}
		select {
		case <-ctx.Done():
			log.Log.Debug("recall goroutine exited", zap.String("volume", volume))
			return
		case <-time.After(backoff):
		}
		// Reopen promptly: the hello on the new stream is what reclaims this
		// client's grants after a server restart, within reclaim_wait. (A
		// server with write caching off set a 30s backoff above; keep it.)
		if backoff < recallMaxBackoff {
			backoff *= 2
			if backoff > recallMaxBackoff {
				backoff = recallMaxBackoff
			}
		}
	}
	log.Log.Debug("recall goroutine exited", zap.String("volume", volume))
}

// waitForReady returns the grpc.WaitForReady(true) call option. Factored
// out so the recall goroutine opener matches the Subscribe consumer pattern.
func waitForReady() grpc.CallOption {
	return grpc.WaitForReady(true)
}

// IsVolumeMounted checks if a volume is mounted
func (m *SingleVolumeMounterImpl) IsVolumeMounted(volume string) bool {
	_, ok := m.mounts.Load(volume)
	return ok
}

// GetMounts returns the mounts
func (m *SingleVolumeMounterImpl) GetMounts() []string {
	mounts := make([]string, 0)
	m.mounts.Range(func(volume string, _ mountHandle) bool {
		mounts = append(mounts, volume)
		return true
	})
	return mounts
}

// Wait blocks until the named volume's FUSE server exits, then releases the
// volume's client-side state. server.Wait() returns when the Serve loop ends —
// for our own Unmount or for an out-of-band detach (a direct `fusermount -u`) —
// so a foreground mount can use this to exit on an external unmount rather than
// blocking on its signal wait forever. No-op if the volume isn't mounted.
func (m *SingleVolumeMounterImpl) Wait(volume string) {
	handle, ok := m.mounts.Load(volume)
	if !ok {
		return
	}
	handle.Wait()
	// The handle is gone; drop bookkeeping so a later Unmount/Close is a clean
	// no-op (and we don't redundantly fusermount an already-detached path).
	_ = m.releaseVolume(volume) // server-exit path: nothing to report to
}

// Unmount unmounts a volume
func (m *SingleVolumeMounterImpl) Unmount(volume string) error {
	handle, ok := m.mounts.Load(volume)
	if !ok {
		return errors.Errorf("volume %s is not mounted", volume)
	}
	mountPath, _ := m.mountPaths.Load(volume)
	if err := handle.Unmount(mountPath); err != nil {
		return err
	}
	if err := m.releaseVolume(volume); err != nil {
		// The FUSE mount is gone; what failed is closing the backend — most
		// importantly the final WAL flush. Unflushed writes stay in wal.db and
		// are replayed by the next mount; say so instead of reporting success.
		log.Log.Error("unmounted volume, but closing its backend failed (unflushed writes stay in wal.db for the next mount)",
			zap.String("volume", volume), zap.Error(err))
		return errors.Wrap(err, "unmounted, but pending writes were not flushed")
	}
	log.Log.Info("unmounted volume", zap.String("volume", volume))
	return nil
}

// releaseVolume drops a volume's bookkeeping and closes its backend/cache.
// It is safe to call concurrently and more than once for the same volume: the
// atomic LoadAndDelete guarantees each backend/persist is closed exactly once,
// which matters because both Unmount (signal path) and Wait (server-exit path)
// can race to release the same volume after a clean unmount.
//
// It returns the backend's Close error (the final WAL flush, if any); callers
// on the failure/exit paths ignore it.
func (m *SingleVolumeMounterImpl) releaseVolume(volume string) error {
	rs, ok := m.releases.Load(volume)
	if !ok {
		return m.doRelease(volume) // nothing registered (mount failed early)
	}
	rs.once.Do(func() {
		rs.err = m.doRelease(volume)
		m.releases.Compute(volume, func(cur *releaseState, loaded bool) (*releaseState, xsync.ComputeOp) {
			// Drop only OUR state: a remount may already have registered a
			// new one for the volume, or ours may already be gone.
			if loaded && cur == rs {
				return nil, xsync.DeleteOp
			}
			return cur, xsync.CancelOp
		})
		close(rs.done)
	})
	<-rs.done
	return rs.err
}

// setWriteCachingOff notes, for WALStats, whether the server allows write caching.
func (m *SingleVolumeMounterImpl) setWriteCachingOff(volume string, off bool) {
	if m.coords == nil {
		return
	}
	if c, ok := m.coords.Load(volume); ok {
		c.SetOff(off)
	}
}

// WALStats reports volume's write-cache state; false when write caching is
// off (or the volume is not mounted).
func (m *SingleVolumeMounterImpl) WALStats(volume string) (wal.Stats, bool) {
	if m.coords == nil {
		return wal.Stats{}, false
	}
	c, ok := m.coords.Load(volume)
	if !ok {
		return wal.Stats{}, false
	}
	return c.Stats(), true
}

func (m *SingleVolumeMounterImpl) doRelease(volume string) error {
	m.mounts.Delete(volume)
	m.mountPaths.Delete(volume)
	var err error
	if be, ok := m.backends.LoadAndDelete(volume); ok {
		var coord *wal.Coordinator
		if m.coords != nil {
			coord, _ = m.coords.Load(volume)
		}
		err = be.Close()
		if coord != nil { // WALStats shows the final flush; a new mount may have its own by now
			m.coords.Compute(volume, func(cur *wal.Coordinator, _ bool) (*wal.Coordinator, xsync.ComputeOp) {
				if cur == coord {
					return nil, xsync.DeleteOp
				}
				return cur, xsync.CancelOp
			})
		}
	}
	if p, ok := m.persists.LoadAndDelete(volume); ok {
		_ = p.Close()
	}
	return err
}

// UnmountAll unmounts all volumes
func (m *SingleVolumeMounterImpl) UnmountAll() error {
	for _, volume := range m.GetMounts() {
		err := m.Unmount(volume)
		if err != nil {
			return err
		}
	}
	return nil
}

// Close closes the mounter
func (m *SingleVolumeMounterImpl) Close() error {
	return m.UnmountAll()
}

// persistGCMetrics adapts *metrics.Metrics to persist.GCMetrics. The adapter
// lives here (not in persist, which must not import metrics, and not in
// metrics, which would reverse the dependency). The embedded *Metrics must be
// non-nil — the caller guards that before wrapping.
type persistGCMetrics struct{ m *metrics.Metrics }

func (a persistGCMetrics) ChunkUnlinked(reason string) { a.m.ChunkUnlinkedInc(reason) }
func (a persistGCMetrics) GhostEntryDeleted()          { a.m.GhostEntryDeletedInc() }
func (a persistGCMetrics) RefcountUnderflow()          { a.m.RefcountUnderflowInc() }
func (a persistGCMetrics) OrphanReclaimed()            { a.m.OrphanReclaimedInc() }
func (a persistGCMetrics) TmpReclaimed()               { a.m.TmpReclaimedInc() }
func (a persistGCMetrics) BudgetEviction()             { a.m.BudgetEvictionInc() }
func (a persistGCMetrics) DiskBytesUsed(n int64)       { a.m.DiskBytesUsedSet(n) }
