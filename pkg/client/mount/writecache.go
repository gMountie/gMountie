package mount

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/client/backend/transport"
	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"
)

// writeCache is what a mount has for wal.enabled; without it there is none of
// this, and every write goes to the server at once.
type writeCache struct {
	grants *delegation.Manager
	coord  *wal.Coordinator
}

// newWriteCache opens the volume's write log in root (the locked cache folder)
// and puts the writes that an earlier mount left there back into view: this has
// to happen before the first read. start sends them to the server.
func (m *SingleVolumeMounterImpl) newWriteCache(volume, root string, params MountParams, inv delegation.CacheInvalidator) (_ *writeCache, err error) {
	quarantine, err := wal.OpenQuarantine(filepath.Join(root, wal.QuarantineFile))
	if err != nil {
		return nil, errors.Wrap(err, "open wal quarantine")
	}
	walLog, err := wal.Open(filepath.Join(root, wal.LogFile))
	if err != nil {
		return nil, errors.Wrap(err, "open wal log")
	}
	defer func() {
		if err != nil {
			_ = walLog.Close()
		}
	}()
	// Group commit: deferred ops reach wal.db in batches (one fsync per
	// batch, always before a flush/fsync/unmount) instead of one durable
	// transaction each.
	walLog.SetGroupCommit(m.wal.CommitDelay, walGroupCommitOps, walGroupCommitBytes)

	grants := delegation.NewManager(inv)
	// The server keeps grants and the replay watermark per (identity, volume,
	// epoch of the log): a new wal.db is never deduplicated against an old one.
	grants.SetWalEpoch(walLog.Epoch())
	overlay := wal.NewOverlay()
	overlay.SetOwner(params.OwnerUID, params.OwnerGID)
	if cm := m.client.Metrics(); cm != nil {
		wal.SetMetrics(cm) // before anything can flush
	}
	coord := wal.NewCoordinator(grants, walLog, overlay,
		wal.WithApplyFactory(func(ctx context.Context) (proto.RpcFs_ApplyClient, error) {
			return m.client.Fs().Apply(ctx)
		}),
		wal.WithVolume(volume),
		// One caller for the whole mount: in squash mode (the default) the
		// server maps every caller to one identity anyway.
		wal.WithCaller(&proto.Caller{
			Owner: &proto.Owner{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())},
			Pid:   uint32(os.Getpid()),
		}),
		wal.WithOnFenced(grants.Fenced),
		wal.WithCaps(m.wal.MaxPendingOps, m.wal.MaxPendingBytes),
		wal.WithFlushTimeout(m.wal.FlushTimeout),
		wal.WithQuarantine(quarantine),
		// Clean unmount (final flush succeeded): release this WAL
		// identity's grants so the next client does not wait
		// reclaim_wait for us. Best-effort: if it fails, the grants
		// just go dormant as after a crash.
		wal.WithOnCleanClose(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := m.client.Fs().ReleaseDelegations(ctx, &proto.ReleaseDelegationsRequest{
				Volume: volume, WalEpoch: walLog.Epoch(), SessionId: m.client.SessionID(),
			}); err != nil && status.Code(err) != codes.FailedPrecondition {
				log.Log.Debug("releasing delegations on unmount failed; they go dormant", zap.Error(err))
			}
		}),
	)
	if err := coord.RebuildOverlay(); err != nil {
		return nil, errors.Wrap(err, "wal: startup overlay rebuild")
	}
	return &writeCache{grants: grants, coord: coord}, nil
}

func (w *writeCache) transportOptions() []transport.BackendOption {
	// coord is also the transport's WireGate: direct wire writes settle
	// the path's pending WAL state first (see transport.WireGate).
	var _ transport.WireGate = w.coord
	return []transport.BackendOption{transport.WithWriteDrain(w.coord), transport.WithDelegationHook(w.grants)}
}

func (w *writeCache) layers() []backendLayer {
	return []backendLayer{
		// Records the path of every change, from which the Manager derives the
		// folder to ask a delegation for.
		{pos: posWritePath, build: func(inner backend.FileSystemBackend) backend.FileSystemBackend {
			return delegation.NewLayer(inner, w.grants)
		}},
		// Serves reads that include the pending writes, and keeps metadata
		// changes in the log. Its Close closes coord.
		{pos: posWAL, build: func(inner backend.FileSystemBackend) backend.FileSystemBackend {
			return wal.NewLayer(inner, w.grants, w.coord)
		}},
	}
}

// start begins sending to the server, the writes of an earlier mount first.
// Closing the backend stops it, so it must only run once that is mounted.
func (w *writeCache) start() {
	w.grants.SetRecallFlusher(w.coord) // before the first recall is answered
	w.coord.StartIntervalFlusher(walFlushInterval)
	w.coord.StartupReplay(context.Background())
}
