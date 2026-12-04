package api

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
)

// WALPolicyOffSuite: a WAL-enabled mount against a server with the default
// server.delegation.policy=off. The server issues no delegations, so the
// client must write through — every mutation is visible on the server
// immediately, without a flush/unmount — and the refused Recall stream must
// not break the mount.
type WALPolicyOffSuite struct{ suite.Suite }

func (s *WALPolicyOffSuite) TestWALClientWritesThroughWhenServerOff() {
	const volName = "wal-off"
	src := s.T().TempDir()
	ctx, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"),
		utils.WithExistingVolume(volName, src),
		utils.WithCache(clientconfig.CacheConfig{
			Enabled:          true,
			SubscribeEnabled: true,
			Path:             s.T().TempDir(),
			MemoryMaxBytes:   64 << 20,
			DiskMaxBytes:     1 << 30,
			ChunkSizeBytes:   1 << 20,
			AttrTTL:          time.Hour,
			DirTTL:           time.Hour,
			NegativeTTL:      time.Second,
		}),
		utils.WithClientWAL(),
		// server.delegation.policy left at the production default: off
	)
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	defer ctx.Close() //nolint:errcheck
	s.Require().NoError(ctx.MountVolumeErr(ctx.GetVolumes()[0]))
	mp := ctx.GetVolumes()[0].GetMountPath()

	s.Require().NoError(os.Mkdir(filepath.Join(mp, "d"), 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(mp, "d", "f.txt"), []byte("landed"), 0o644))
	s.Require().NoError(os.Rename(filepath.Join(mp, "d", "f.txt"), filepath.Join(mp, "d", "g.txt")))

	// Enough creates in one directory that a server WITH delegations would
	// grant the subtree and the WAL would start deferring.
	for i := 0; i < 200; i++ {
		s.Require().NoError(os.WriteFile(filepath.Join(mp, "d", fmt.Sprintf("n%03d", i)), []byte("x"), 0o644))
	}

	// Straight on the server's disk, with the mount still up: nothing was
	// deferred.
	entries, err := os.ReadDir(filepath.Join(src, "d"))
	s.Require().NoError(err)
	s.Len(entries, 201, "every create must already be on the server")
	got, err := os.ReadFile(filepath.Join(src, "d", "g.txt"))
	s.Require().NoError(err, "a write-through mutation must already be on the server")
	s.Equal("landed", string(got))
	_, err = os.Stat(filepath.Join(src, "d", "f.txt"))
	s.True(os.IsNotExist(err))
}

func TestWALPolicyOffSuite(t *testing.T) {
	suite.Run(t, new(WALPolicyOffSuite))
}
