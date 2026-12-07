package torture

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// O_APPEND across clients (#265): the kernel computes an append's offset from
// its cached file size, which another client may have outgrown. The server
// must append at the real end of file, or concurrent appenders overwrite each
// other's records.

func (s *TortureSuite) TestConcurrentAppendsFromTwoClients() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	b, unmountB := s.addMount(e, "B")
	defer func() { unmountB(); _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	s.Require().NoError(os.WriteFile(filepath.Join(e.first.root, "log"), nil, 0o644))
	time.Sleep(200 * time.Millisecond)
	const n = 200
	var wg sync.WaitGroup
	for _, c := range []struct{ root, tag string }{{e.first.root, "A"}, {b.root, "B"}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f, err := os.OpenFile(filepath.Join(c.root, "log"), os.O_WRONLY|os.O_APPEND, 0)
			if !s.NoError(err) {
				return
			}
			defer f.Close()
			for i := range n {
				_, _ = fmt.Fprintf(f, "%s%03d\n", c.tag, i)
			}
		}()
	}
	wg.Wait()
	got, err := os.ReadFile(filepath.Join(e.src, "log"))
	s.Require().NoError(err)
	s.Equal(2*n, bytes.Count(got, []byte("\n")), "no appended record lost (server has %d bytes)", len(got))
	for _, tag := range []string{"A", "B"} {
		for i := range n {
			s.Require().Contains(string(got), fmt.Sprintf("%s%03d\n", tag, i))
		}
	}
}

// TestAppendAfterOtherClientGrewFile: B appends after A grew the file behind
// B's cached size — B's record lands after A's data, not on top of it.
func (s *TortureSuite) TestAppendAfterOtherClientGrewFile() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	b, unmountB := s.addMount(e, "B")
	defer func() { unmountB(); _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	s.Require().NoError(os.WriteFile(filepath.Join(e.first.root, "j"), []byte("one\n"), 0o644))
	time.Sleep(200 * time.Millisecond)
	fb, err := os.OpenFile(filepath.Join(b.root, "j"), os.O_WRONLY|os.O_APPEND, 0)
	s.Require().NoError(err)
	_, err = fb.WriteString("two\n")
	s.Require().NoError(err)
	s.Require().NoError(fb.Sync()) // B's buffered write reaches the server first
	fa, err := os.OpenFile(filepath.Join(e.first.root, "j"), os.O_WRONLY|os.O_APPEND, 0)
	s.Require().NoError(err)
	_, err = fa.WriteString("three-from-A\n")
	s.Require().NoError(err)
	s.Require().NoError(fa.Close())
	_, err = fb.WriteString("four\n") // B's kernel still thinks the file ends after "two"
	s.Require().NoError(err)
	s.Require().NoError(fb.Close())
	got, _ := os.ReadFile(filepath.Join(e.src, "j"))
	s.Equal("one\ntwo\nthree-from-A\nfour\n", string(got))
}
