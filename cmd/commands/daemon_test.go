//go:build linux

package commands

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"
)

type DaemonSuite struct{ suite.Suite }

func TestDaemonSuite(t *testing.T) { suite.Run(t, new(DaemonSuite)) }

func (s *DaemonSuite) TestStripsDaemonFlagAndKeepsRest() {
	args := buildDaemonChildArgs([]string{"mount", "admin@host/shared", "/mnt", "--daemon"})
	s.NotContains(args, "--daemon")
	s.Contains(args, "mount")
	s.Contains(args, "admin@host/shared")
	s.Contains(args, "/mnt")
}

func (s *DaemonSuite) TestStripsDaemonEqualsForm() {
	args := buildDaemonChildArgs([]string{"mount", "/mnt", "--daemon=true"})
	for _, a := range args {
		s.NotContains(a, "--daemon")
	}
}

func (s *DaemonSuite) TestParentWaitsForReadyViaSeam() {
	fake := &fakeDaemonizer{ready: true}
	err := daemonize(fake, []string{"gmountie", "mount", "/mnt", "--daemon"}, "secret", "/mnt")
	s.Require().NoError(err)
	s.True(fake.spawned)
}

func (s *DaemonSuite) TestParentReportsChildFailure() {
	fake := &fakeDaemonizer{ready: false}
	err := daemonize(fake, []string{"gmountie", "mount", "/mnt", "--daemon"}, "secret", "/mnt")
	s.Require().Error(err)
}

// TestDaemonizePassesPasswordToSeam proves the resolved password reaches the
// daemonizer seam (so it can be handed over the pipe) rather than the
// environment (CQ-L2).
func (s *DaemonSuite) TestDaemonizePassesPasswordToSeam() {
	fake := &fakeDaemonizer{ready: true}
	err := daemonize(fake, []string{"gmountie", "mount", "/mnt", "--daemon"}, "s3cr3t", "/mnt")
	s.Require().NoError(err)
	s.Equal("s3cr3t", fake.gotPassword)
}

type fakeDaemonizer struct {
	ready       bool
	spawned     bool
	gotPassword string
	gotLog      string
}

func (f *fakeDaemonizer) spawnAndAwaitReady(childArgs []string, password, logPath string) error {
	f.spawned = true
	f.gotPassword = password
	f.gotLog = logPath
	if !f.ready {
		return errReady
	}
	return nil
}

// TestDaemonChildEnvironStripsPassword proves the detached child's env is built
// WITHOUT GMOUNTIE_AUTH_PASSWORD even when the parent has it set: the secret
// rides the password pipe, not the child's /proc/<pid>/environ (CQ-L2). The
// daemon-child marker is still present.
func (s *DaemonSuite) TestDaemonChildEnvironStripsPassword() {
	parent := []string{"PATH=/usr/bin", passwordEnvVar + "=hunter2", "HOME=/home/x"}
	env := daemonChildEnviron(parent)
	for _, e := range env {
		s.NotContains(e, passwordEnvVar+"=", "password env must be stripped from the child")
	}
	s.Contains(env, daemonChildEnv+"=1", "child marker must be set")
	s.Contains(env, "PATH=/usr/bin", "unrelated env must be preserved")
	s.Contains(env, "HOME=/home/x")
}

// TestReadDaemonPasswordRoundTrip proves the child-side reader recovers exactly
// what the parent wrote to the password pipe — the out-of-band hand-off that
// keeps the secret out of the child's environment (CQ-L2).
func (s *DaemonSuite) TestReadDaemonPasswordRoundTrip() {
	pr, pw, err := os.Pipe()
	s.Require().NoError(err)
	go func() {
		_, _ = pw.WriteString("hunter2")
		_ = pw.Close()
	}()
	s.Equal("hunter2", readDaemonPassword(pr))
}

// TestReadDaemonPasswordEmpty proves an EOF-only pipe (no secret sent, e.g. an
// mtls daemon mount) yields "" rather than blocking or erroring.
func (s *DaemonSuite) TestReadDaemonPasswordEmpty() {
	pr, pw, err := os.Pipe()
	s.Require().NoError(err)
	s.Require().NoError(pw.Close())
	s.Empty(readDaemonPassword(pr))
}

// TestReadDaemonPasswordNilFile proves a missing fd (not a daemon child) is a
// safe no-op.
func (s *DaemonSuite) TestReadDaemonPasswordNilFile() {
	s.Empty(readDaemonPassword(nil))
}

// TestApplyDaemonPasswordNoopOutsideChild proves the child-side apply is inert
// when not a daemon child (no fd 4, no env mutation, no panic).
func (s *DaemonSuite) TestApplyDaemonPasswordNoopOutsideChild() {
	s.T().Setenv(passwordEnvVar, "")
	s.NotPanics(applyDaemonPassword)
	s.Empty(os.Getenv(passwordEnvVar))
}

// The ready pipe now carries the child's real failure reason so the parent can
// report it instead of a generic timeout (issue #114). interpretReadyMsg is the
// pure parser the parent applies to whatever the child wrote.
func (s *DaemonSuite) TestReadyMsgSuccess() {
	s.Require().NoError(interpretReadyMsg(daemonReadyMsg, "/tmp/log"))
}

func (s *DaemonSuite) TestReadyMsgPropagatesChildError() {
	err := interpretReadyMsg(daemonErrPrefix+"open cache persist: cache directory is locked by another process", "/tmp/log")
	s.Require().Error(err)
	s.Contains(err.Error(), "cache directory is locked", "the real cause must reach the parent")
	s.Contains(err.Error(), "/tmp/log", "the log path is still pointed to")
	s.NotContains(err.Error(), "timed out", "a signalled error is not a timeout")
}

func (s *DaemonSuite) TestReadyMsgEmptyIsTimeout() {
	err := interpretReadyMsg("", "/tmp/log")
	s.Require().ErrorIs(err, errReady)
	s.Contains(err.Error(), "timed out or child exited")
}

// signalDaemonError is a no-op outside a daemon child (no readyFD), so it must
// not panic and must ignore a nil error.
func (s *DaemonSuite) TestSignalDaemonErrorNoopOutsideChild() {
	s.NotPanics(func() { signalDaemonError(nil) })
	s.NotPanics(func() { signalDaemonError(errReady) })
}

// TestDaemonLogPerMountpoint: each daemon mount logs to its own file (all
// used to share one unrotated mount-daemon.log).
func (s *DaemonSuite) TestDaemonLogPerMountpoint() {
	a, b := daemonLogPath("/mnt/a"), daemonLogPath("/mnt/b")
	s.NotEqual(a, b)
	s.Contains(a, "mount-mnt_a.log")
	fake := &fakeDaemonizer{ready: true}
	s.Require().NoError(daemonize(fake, []string{"gmountie", "mount", "/mnt/a", "--daemon"}, "", "/mnt/a"))
	s.Equal(a, fake.gotLog)
}

// TestRotateIfLarge: a log over the cap moves to .1 when the next daemon for
// the mountpoint starts.
func (s *DaemonSuite) TestRotateIfLarge() {
	p := filepath.Join(s.T().TempDir(), "m.log")
	s.Require().NoError(os.WriteFile(p, make([]byte, daemonLogMaxBytes+1), 0o600))
	rotateIfLarge(p)
	_, err := os.Stat(p + ".1")
	s.Require().NoError(err)
	_, err = os.Stat(p)
	s.True(os.IsNotExist(err))
}

// TestChildArgsNeverCarryThePassword: arguments are readable by every user on
// the machine for as long as the mount lives.
func (s *DaemonSuite) TestChildArgsNeverCarryThePassword() {
	for _, given := range [][]string{
		{"-p", "s3cret"}, {"-ps3cret"}, {"-p=s3cret"}, {"--password", "s3cret"}, {"--password=s3cret"}, {"-vp", "s3cret"},
		{"--set", "auth.password=s3cret"}, {"--set=auth.password=s3cret"}, {"--set", "Auth.Password=s3cret"},
	} {
		args := append(append([]string{"mount", "a@h/v"}, given...), "/mnt", "--profile", "prod")
		child := buildDaemonChildArgs(args)
		s.NotContains(strings.Join(child, " "), "s3cret", "%v", given)
		want := []string{"mount", "a@h/v", "/mnt", "--profile", "prod"}
		if given[0] == "-vp" {
			want = []string{"mount", "a@h/v", "-v", "/mnt", "--profile", "prod"}
		}
		s.Equal(want, child, "%v", given)
	}
}
