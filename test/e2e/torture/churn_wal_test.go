package torture

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// churn runs workers goroutines doing random WriteFile / Remove / Rename /
// Mkdir / ReadDir over the 12 names root/c/n0..n11 for dur. Errors are
// expected (the names race); only the end state is checked.
func churn(root string, dur time.Duration, workers int) {
	var wg sync.WaitGroup
	stop := time.Now().Add(dur)
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := uint32(w*7919 + 1)
			next := func(n int) int { r ^= r << 13; r ^= r >> 17; r ^= r << 5; return int(r % uint32(n)) }
			for time.Now().Before(stop) {
				a := filepath.Join(root, "c", fmt.Sprintf("n%d", next(12)))
				b := filepath.Join(root, "c", fmt.Sprintf("n%d", next(12)))
				switch next(6) {
				case 0, 1:
					_ = os.WriteFile(a, []byte("x"), 0o644)
				case 2:
					_ = os.Remove(a)
				case 3:
					_ = os.Rename(a, b)
				case 4:
					_ = os.Mkdir(a, 0o755)
				case 5:
					_, _ = os.ReadDir(filepath.Join(root, "c"))
				}
			}
		}()
	}
	wg.Wait()
}

func listing(dir string) (map[string]bool, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	m := map[string]bool{}
	for _, x := range ents {
		m[x.Name()] = x.IsDir()
	}
	return m, nil
}

// TestWALConcurrentChurnConverges (#279): concurrent namespace churn under
// write caching records only ops the server accepts in log order — nothing is
// quarantined — and after flush the server holds exactly what the mount showed.
// It used to diverge (open handles recorded writes under names a concurrent
// deferred rename/unlink had moved or freed) and then hang (#296).
func (s *TortureSuite) TestWALConcurrentChurnConverges() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	m := e.first.root
	s.deferredDir(e) // the root is write-delegated from here on
	s.Require().NoError(os.Mkdir(filepath.Join(m, "c"), 0o755))

	done := make(chan struct{})
	go func() { defer close(done); churn(m, 3*time.Second, 32) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		s.FailNow("churn never finished: the mount hung")
	}
	view, err := listing(filepath.Join(m, "c"))
	s.Require().NoError(err)
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))

	srv, err := listing(filepath.Join(e.src, "c"))
	s.Require().NoError(err)
	s.Equal(view, srv, "server after flush must equal what the mount showed")
	q, err := wal.ReadQuarantine(filepath.Join(e.cachePath, e.volume, wal.QuarantineFile))
	s.Require().NoError(err)
	s.Empty(q, "the server refused deferred ops: they were recorded against the wrong names")
}
