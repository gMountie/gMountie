package torture

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// TestTwoFdsKeepWriteOrder: small writes are buffered per fd, but the file must
// end up as if each had been applied when it was made.
func (s *TortureSuite) TestTwoFdsKeepWriteOrder() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	p := filepath.Join(e.first.root, "f")
	open := func(flags int) *os.File {
		f, err := os.OpenFile(p, flags, 0o644)
		s.Require().NoError(err)
		return f
	}
	a := open(os.O_CREATE | os.O_RDWR)
	_, err := a.WriteAt([]byte("OLD OLD\n"), 0)
	s.Require().NoError(err)
	b := open(os.O_WRONLY)
	_, err = b.WriteAt([]byte("NEW"), 0)
	s.Require().NoError(err)
	s.Require().NoError(b.Close())
	c := open(os.O_WRONLY | os.O_APPEND) // echo line >> f, while a is open
	_, err = c.WriteString("line\n")
	s.Require().NoError(err)
	s.Require().NoError(c.Close())
	s.Require().NoError(a.Close())
	got, err := os.ReadFile(filepath.Join(e.src, "f"))
	s.Require().NoError(err)
	s.Equal("NEW OLD\nline\n", string(got))
}

// TestLockedCounterLosesNoUpdate: lock, read, add one, write, unlock, on two
// clients that each keep the file open.
func (s *TortureSuite) TestLockedCounterLosesNoUpdate() {
	_, a, b := s.lockEnv()
	s.Require().NoError(os.WriteFile(a, []byte("00000000"), 0o644))
	const each = 60
	errs := make(chan error, 2)
	for _, p := range []string{a, b} {
		f, err := os.OpenFile(p, os.O_RDWR, 0)
		s.Require().NoError(err)
		defer f.Close()
		go func() {
			for range each {
				if err := lockedIncrement(f); err != nil {
					errs <- err
					return
				}
				time.Sleep(time.Millisecond)
			}
			errs <- nil
		}()
	}
	s.Require().NoError(<-errs)
	s.Require().NoError(<-errs)
	got, err := os.ReadFile(a)
	s.Require().NoError(err)
	s.Equal(fmt.Sprintf("%08d", 2*each), string(got))
}

func lockedIncrement(f *os.File) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	buf := make([]byte, 8)
	if _, err := f.ReadAt(buf, 0); err != nil {
		return err
	}
	n, err := strconv.Atoi(string(buf))
	if err != nil {
		return err
	}
	if _, err := f.WriteAt(fmt.Appendf(nil, "%08d", n+1), 0); err != nil {
		return err
	}
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

// TestLogSurvivesALongOutage: a program appending a line at a time through an
// outage longer than the retry window (but within the session's grace period)
// loses no line it was not told about, and the file has no holes.
func (s *TortureSuite) TestLogSurvivesALongOutage() {
	e := s.newEnv(serverconfig.DelegationPolicyOff, utils.WithProxy(),
		utils.WithRetryWindow(2*time.Second), utils.WithSessionGracePeriod(time.Minute))
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	f, err := os.OpenFile(filepath.Join(e.first.root, "log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	s.Require().NoError(err)
	var accepted []string
	refused := 0
	appendFor := func(d time.Duration) {
		for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			line := fmt.Sprintf("line %04d", len(accepted)+refused)
			if _, err := f.WriteString(line + "\n"); err != nil {
				refused++
			} else {
				accepted = append(accepted, line)
			}
		}
	}
	appendFor(time.Second)
	e.ctx.Proxy().Sever()
	appendFor(7 * time.Second)
	e.ctx.Proxy().Restore()
	appendFor(4 * time.Second)
	s.Require().NoError(f.Close())
	got, err := os.ReadFile(filepath.Join(e.src, "log"))
	s.Require().NoError(err)
	s.NotContains(string(got), "\x00", "hole in the file")
	lines := strings.Fields(strings.ReplaceAll(string(got), "line ", "line_"))
	missing := 0
	for _, l := range accepted {
		if !slices.Contains(lines, strings.ReplaceAll(l, " ", "_")) {
			missing++
		}
	}
	s.Zero(missing, "of %d accepted lines (%d were refused)", len(accepted), refused)
	s.Greater(len(accepted), 60, "appending must go on after the outage")
}

// TestFtruncateOnReadOnlyFile: an fd open for writing may truncate whatever the
// file's mode says; tar and cp extend sparse 0444 files this way.
func (s *TortureSuite) TestFtruncateOnReadOnlyFile() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	f, err := os.OpenFile(filepath.Join(e.first.root, "ro"), os.O_CREATE|os.O_WRONLY, 0o444)
	s.Require().NoError(err)
	defer f.Close()
	_, err = f.WriteString("data")
	s.Require().NoError(err)
	s.Require().NoError(f.Truncate(1 << 20))
	fi, err := f.Stat()
	s.Require().NoError(err)
	s.Equal(int64(1<<20), fi.Size())
}
