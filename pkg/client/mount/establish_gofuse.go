package mount

import (
	"os"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/config"
	gofuse "go.gmountie.dev/gmountie/pkg/client/fuse/gofuse"

	gofs "github.com/hanwen/go-fuse/v3/fs"
	"github.com/hanwen/go-fuse/v3/fuse"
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

// establishMount mounts via go-fuse: the kernel FUSE driver on Linux, macFUSE
// on darwin. UID/GID rewriting is done by the identity backend layer (composed
// in single.go), not here.
func establishMount(mountPath, volume, endpoint string, backend backend.FileSystemBackend, cfg *config.FUSEConfig, maxWrite int, defaultPermissions bool) (mountHandle, error) {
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
		if cfg.AllowOther && os.Geteuid() != 0 {
			err = errors.Wrap(err, "fuse.allow_other needs the line user_allow_other in /etc/fuse.conf")
		}
		return nil, errors.Wrap(err, "mount fail")
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		if uerr := server.Unmount(); uerr != nil {
			_ = lazyUnmount(mountPath)
		}
		// The probe reads the volume's folder, so this is the server's answer.
		if errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
			return nil, errors.Errorf("mount fail: the server may not open the folder of volume %q for you (%v) — its admin "+
				"should check who owns the folder and the volume's mapping", volume, err)
		}
		return nil, errors.Wrap(wrapMountError(err), "mount fail")
	}
	return &gofuseHandle{server: server, root: root}, nil
}
