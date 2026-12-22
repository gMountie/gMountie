package torture

import (
	"bufio"
	"context"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// TestGitWorkloadWAL runs git on a write-caching mount: clone, commits, gc
// and fsck, then checks the repository the server ends up with. git is the
// workload that broke write caching in ways the random-op model did not:
// it reads back symlinks it just made, writes 0444 object files through the
// create fd, keeps its cwd inside directories created moments before, and
// rewrites small files (config, index) between bursts of larger ones — the
// pattern that exposed a group-commit buffer-aliasing corruption.
func (s *TortureSuite) TestGitWorkloadWAL() {
	if _, err := osexec.LookPath("git"); err != nil {
		s.T().Skip("git not installed")
	}
	home := s.T().TempDir()
	git := func(dir string, args ...string) string {
		s.T().Helper()
		cmd := utils.CommandIn(context.Background(), dir, "git", append([]string{
			"-c", "user.name=t", "-c", "user.email=t@t",
			"-c", "gc.auto=0", "-c", "gc.autoDetach=false", "-c", "core.symlinks=true",
		}, args...)...)
		cmd.Env = append(os.Environ(), "HOME="+home, "GIT_CONFIG_NOSYSTEM=1")
		out, err := cmd.CombinedOutput()
		s.Require().NoError(err, "git %s in %s: %s", strings.Join(args, " "), dir, out)
		return strings.TrimSpace(string(out))
	}

	// A source repo with nested dirs, a symlink, a binary file and history.
	src := s.T().TempDir()
	git(src, "init", "-q", "-b", "main")
	for i := 0; i < 40; i++ {
		p := filepath.Join(src, "pkg", "m"+strconv.Itoa(i%5), "f"+strconv.Itoa(i)+".go")
		s.Require().NoError(os.MkdirAll(filepath.Dir(p), 0o755))
		s.Require().NoError(os.WriteFile(p, []byte(strings.Repeat("package m // "+strconv.Itoa(i)+"\n", 50+i)), 0o644))
	}
	bin := make([]byte, 64<<10)
	for i := range bin {
		bin[i] = byte(i * 7)
	}
	s.Require().NoError(os.WriteFile(filepath.Join(src, "logo.png"), bin, 0o644))
	s.Require().NoError(os.Symlink("pkg/m0", filepath.Join(src, "link")))
	git(src, "add", "-A")
	git(src, "commit", "-qm", "init")

	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	repo := filepath.Join(s.deferredDir(e), "repo")
	git(e.first.root, "clone", "-q", src, repo)

	const commits = 10
	for i := 0; i < commits; i++ {
		f, err := os.OpenFile(filepath.Join(repo, "README.md"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		s.Require().NoError(err)
		_, err = f.WriteString("edit " + strconv.Itoa(i) + "\n")
		s.Require().NoError(err)
		s.Require().NoError(f.Close())
		git(repo, "add", "-A")
		git(repo, "commit", "-qm", "c"+strconv.Itoa(i))
	}
	git(repo, "gc", "-q")
	git(repo, "fsck", "--no-progress")
	wantHead := git(repo, "rev-parse", "HEAD")

	// Unmount flushes everything; the server's copy must be a sound repo
	// with the same history, and nothing may have been quarantined.
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	s.Positive(e.applies.Load(), "the writes went through the write cache")
	entries, err := wal.ReadQuarantine(filepath.Join(e.cacheRoot(), wal.QuarantineFile))
	s.Require().NoError(err)
	s.Empty(entries, "no write may be quarantined")

	rel, err := filepath.Rel(e.first.root, repo)
	s.Require().NoError(err)
	server := filepath.Join(e.src, rel)
	git(server, "fsck", "--no-progress", "--strict")
	s.Equal(wantHead, git(server, "rev-parse", "HEAD"))
	s.Equal(strconv.Itoa(commits+1), git(server, "rev-list", "--count", "HEAD"))
	s.Empty(git(server, "status", "--porcelain"), "worktree and index agree on the server")
	s.Equal("pkg/m0", git(server, "cat-file", "-p", "HEAD:link"), "the symlink survived")
}

// TestCwdSurvivesFlushWAL: a process whose cwd is a directory created under
// write caching keeps it after the directory is flushed. The directory is
// known to the kernel under a synthetic inode until the flush; a lookup
// that then handed the kernel the server's inode made it drop the dentry,
// and getcwd failed ("Unable to read current working directory" in git gc).
func (s *TortureSuite) TestCwdSurvivesFlushWAL() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive) // production FUSE timeouts: the kernel caches the dentry
	dir := s.deferredDir(e)

	// The child sits in dir across the flush, then asks for its cwd.
	child := utils.CommandIn(context.Background(), dir, "sh", "-c", "echo ready; read _; pwd -P")
	stdin, err := child.StdinPipe()
	s.Require().NoError(err)
	stdout, err := child.StdoutPipe()
	s.Require().NoError(err)
	var stderr strings.Builder
	child.Stderr = &stderr
	s.Require().NoError(child.Start())
	out := bufio.NewReader(stdout)
	_, err = out.ReadString('\n') // "ready": it is in dir now
	s.Require().NoError(err)

	// fsync on a write-cached file flushes the whole log, dir included.
	f, err := os.Create(filepath.Join(dir, "f"))
	s.Require().NoError(err)
	s.Require().NoError(f.Sync())
	s.Require().NoError(f.Close())
	// Past the kernel's entry timeout a path walk revalidates the dentry
	// with a fresh lookup — the step that dropped it.
	time.Sleep(clientconfig.DefaultFUSEEntryTimeout + 500*time.Millisecond)
	_, err = os.Stat(filepath.Join(dir, "f"))
	s.Require().NoError(err)

	s.Require().NoError(stdin.Close())
	cwd, err := io.ReadAll(out)
	s.Require().NoError(err)
	s.Require().NoError(child.Wait(), "pwd: %s", stderr.String())
	s.Equal(dir, strings.TrimSpace(string(cwd)))
}

// deferredDir returns a new directory created under write caching, i.e. a
// deferred mkdir known by a synthetic inode. Delegation is granted lazily
// (early ops write through), so it retries until a mkdir is deferred.
func (s *TortureSuite) deferredDir(e *env) string {
	var dir string
	s.Require().Eventually(func() bool {
		dir = filepath.Join(e.first.root, "d"+strconv.FormatInt(time.Now().UnixNano(), 36))
		s.Require().NoError(os.Mkdir(dir, 0o755))
		fi, err := os.Stat(dir)
		s.Require().NoError(err)
		return fi.Sys().(*syscall.Stat_t).Ino >= backend.SyntheticInoBase
	}, 10*time.Second, 100*time.Millisecond, "write caching never deferred a mkdir")
	return dir
}
