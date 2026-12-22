package wal_e2e

import (
	"os"
	"path/filepath"
	"time"

	clientdelegation "go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/pkg/client/mount"
	"go.gmountie.dev/gmountie/pkg/proto"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// TestRemountAfterCrashReclaims: a client that crashed with pending writes and
// mounts again gets its own grant back. The server still holds the grant for
// the crashed session. The mount's first request used to reach the server
// before the client had said who it is: it waited reclaim_wait for "the
// holder", fenced it, and the pending writes were quarantined although nobody
// else used the volume.
func (s *WalE2ESuite) TestRemountAfterCrashReclaims() {
	r := s.Require()
	src := s.T().TempDir()
	cacheCfg, err := clientconfig.NewCacheConfig(nil)
	r.NoError(err)
	cacheCfg.Path = s.T().TempDir()
	tc, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("user", "pass"),
		utils.WithExistingVolume("testvol", src),
		utils.WithDelegationPolicy(serverconfig.DelegationPolicySubtree),
		utils.WithCache(*cacheCfg),
		utils.WithClientWAL(),
	)
	r.NoError(err)
	defer func() { _ = tc.Close() }()
	r.NoError(tc.Start())

	// The client that will crash: it holds the whole volume, and its log holds
	// a file that the server does not have.
	crashed, err := tc.NewClientAs("user", "pass")
	r.NoError(err)
	defer func() { _ = crashed.Close() }()
	root := mount.CacheRoot(cacheCfg.Path, tc.GetClient().GetEndpoint(), "testvol")
	r.NoError(os.MkdirAll(root, 0o700))
	log, err := wal.Open(filepath.Join(root, "wal.db"))
	r.NoError(err)
	reply, err := crashed.Fs().Mkdir(bg(), &proto.MkdirRequest{
		Volume: "testvol", Path: "dir", Mode: 0o755, RequestId: "seed", SessionId: crashed.SessionID(),
		Caller:     &proto.Caller{Owner: &proto.Owner{Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}},
		Delegation: &proto.DelegationRequest{Root: ".", WalEpoch: log.Epoch()},
	})
	r.NoError(err)
	r.Equal(proto.FsError_FS_OK, reply.GetStatus())
	r.NotEmpty(reply.GetGrant().GetGrantedRoot())
	mgr := clientdelegation.NewManager(&trackingInvalidator{})
	mgr.SetWalEpoch(log.Epoch())
	mgr.Apply(reply.GetGrant())
	coord := wal.NewCoordinator(mgr, log, wal.NewOverlay(), wal.WithVolume("testvol"))
	r.NoError(coord.RecordOp(wal.Op{Kind: wal.OpCreate, Path: "dir/f", Mode: 0o644}))
	r.NoError(coord.RecordOp(wal.Op{Kind: wal.OpWrite, Path: "dir/f", Data: []byte("survivor")}))
	r.NoError(log.Close()) // the crash: nothing is flushed, the session stays

	start := time.Now()
	v := tc.GetVolumes()[0]
	r.NoError(tc.MountVolumeErr(v))
	defer func() { _ = tc.UnmountVolume(v) }()
	r.Eventually(func() bool {
		b, _ := os.ReadFile(filepath.Join(src, "dir", "f"))
		return string(b) == "survivor"
	}, 10*time.Second, 20*time.Millisecond, "the crashed client's write must reach the server")
	r.Less(time.Since(start), 10*time.Second, "the mount must not wait for its own old session")
}
