//go:build !cgofuse

package mount

import (
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/config"
	gofuse "go.gmountie.dev/gmountie/pkg/client/fuse/gofuse"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/pkg/errors"
)

// gofuseHandle wraps a go-fuse server as a mountHandle.
type gofuseHandle struct {
	server *fuse.Server
	root   gofs.InodeEmbedder
}

// kernelNotifier lets remote (Subscribe) changes invalidate the kernel's
// dentry/attr/page caches for this mount (see gofuse.KernelNotifier).
func (h *gofuseHandle) kernelNotifier() backend.RemoteChangeListener {
	return gofuse.KernelNotifier(h.root)
}

func (h *gofuseHandle) Wait() { h.server.Wait() }
func (h *gofuseHandle) Unmount(mountPath string) error {
	return stopServer(h.server, mountPath)
}

// establishGoFuse mounts via go-fuse (Linux default; macFUSE on darwin). Mirrors
// the prior inline body of SingleVolumeMounterImpl.Mount.
func establishGoFuse(mountPath, volume, endpoint string, backend backend.FileSystemBackend, cfg *config.FUSEConfig, maxWrite int, metaTimeout time.Duration, defaultPermissions bool) (mountHandle, error) {
	// metaTimeout is unused on the go-fuse path (kept for signature symmetry with the cgofuse
	// mounter; retryOp owns the effective per-op deadline). UID/GID rewriting is
	// done by the identity backend layer (composed in single.go), not here.
	root := gofuse.NewMountieRoot(backend, cfg.DirectIO)
	mountOpts := createMountOptions(endpoint, volume, cfg, maxWrite, defaultPermissions)
	fsOpts := buildFSOptions(mountOpts, cfg)
	// gofs.Mount inlined for two reasons: POSIX lock owners are only visible
	// at the raw layer, so the raw filesystem is wrapped (#268); and when the
	// post-mount readiness probe (WaitMount) fails, go-fuse returns the error
	// but leaves the KERNEL mount in place — a dead mountpoint ("Transport
	// endpoint is not connected") that every retry then trips over (#272), so
	// it is unmounted before the failure is reported.
	raw := gofuse.WithPOSIXLockOwners(gofs.NewNodeFS(root, fsOpts))
	server, err := fuse.NewServer(raw, mountPath, &fsOpts.MountOptions)
	if err := wrapMountError(err); err != nil {
		return nil, errors.Wrap(err, "mount fail")
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		if uerr := server.Unmount(); uerr != nil {
			_ = lazyUnmount(mountPath)
		}
		return nil, errors.Wrap(wrapMountError(err), "mount fail")
	}
	return &gofuseHandle{server: server, root: root}, nil
}
