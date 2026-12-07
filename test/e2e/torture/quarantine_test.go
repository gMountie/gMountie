package torture

import (
	"os"
	"path/filepath"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// TestWriteToQuarantinedPathReturns (#296): once the server refuses a deferred
// op and its paths are quarantined, later writes to those paths are applied
// synchronously — they return (here with the server's error) instead of
// spinning on the quarantine refusal forever.
func (s *TortureSuite) TestWriteToQuarantinedPathReturns() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	m := e.first.root
	s.Require().NoError(os.WriteFile(filepath.Join(e.src, "w"), []byte("server"), 0o644))
	s.deferredDir(e) // the root is write-delegated from here on
	f, err := os.OpenFile(filepath.Join(m, "w"), os.O_WRONLY, 0)
	s.Require().NoError(err)
	_, err = f.WriteAt([]byte("deferred"), 0)
	s.Require().NoError(err)
	s.Require().NoError(f.Close()) // the write is deferred in the log
	// Behind the client's back the file goes away: the replayed write is
	// refused (ENOENT) and "w" is quarantined, while the grant stays held.
	s.Require().NoError(os.Remove(filepath.Join(e.src, "w")))
	sync, err := os.Create(filepath.Join(m, "sync"))
	s.Require().NoError(err)
	_ = sync.Sync() // flushes the log
	s.Require().NoError(sync.Close())

	done := make(chan error, 1)
	go func() { done <- os.WriteFile(filepath.Join(m, "w"), []byte("again"), 0o644) }()
	select {
	case err := <-done:
		s.Require().NoError(err, "written synchronously")
	case <-time.After(15 * time.Second):
		s.FailNow("a write to a quarantined path never returned (#296)")
	}
	b, err := os.ReadFile(filepath.Join(e.src, "w"))
	s.Require().NoError(err)
	s.Equal("again", string(b), "a poisoned path is written synchronously: the server has it at once")
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
}
