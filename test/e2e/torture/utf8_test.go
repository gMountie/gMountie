package torture

import (
	"os"
	"path/filepath"
	"sort"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// File names are bytes, not UTF-8 text (#263): proto3 `string` fields used to
// reject a non-UTF-8 name at (un)marshal time, so one such name made its whole
// directory unreadable (EIO) and creating one failed. They must round-trip
// byte-exact, with write caching off and on (whose log also stores names).

const badName = "bad\xff\xfe-name"

func dirNames(dir string) []string {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return []string{"ERROR: " + err.Error()}
	}
	var out []string
	for _, e := range ents {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

// TestNonUTF8NameOnServerIsListedAndReadable: a non-UTF-8 name created on the
// server is listed with its siblings and can be stat'ed and read.
func (s *TortureSuite) TestNonUTF8NameOnServerIsListedAndReadable() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	s.Require().NoError(os.WriteFile(filepath.Join(e.src, badName), []byte("data"), 0o644))
	s.Require().NoError(os.WriteFile(filepath.Join(e.src, "good"), nil, 0o644))

	s.Equal([]string{badName, "good"}, dirNames(e.first.root), "the whole directory lists, the odd name byte-exact")
	b, err := os.ReadFile(filepath.Join(e.first.root, badName))
	s.Require().NoError(err)
	s.Equal("data", string(b))
}

// TestNonUTF8NameCreatedOnMount: a non-UTF-8 name created (and renamed) on
// the mount reaches the server byte-exact.
func (s *TortureSuite) TestNonUTF8NameCreatedOnMount() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	m := e.first.root
	s.Require().NoError(os.WriteFile(filepath.Join(m, badName), []byte("x"), 0o644))
	s.Require().NoError(os.Mkdir(filepath.Join(m, "d\xc3"), 0o755))
	s.Require().NoError(os.Rename(filepath.Join(m, badName), filepath.Join(m, "d\xc3", badName+"2")))
	s.Equal([]string{"d\xc3"}, dirNames(e.src))
	s.Equal([]string{badName + "2"}, dirNames(filepath.Join(e.src, "d\xc3")))
}

// TestNonUTF8NameUnderWriteCaching: deferred ops on non-UTF-8 names are
// stored in the WAL and replayed to the server under the exact same names.
func (s *TortureSuite) TestNonUTF8NameUnderWriteCaching() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	dir := s.deferredDir(e)
	s.Require().NoError(os.WriteFile(filepath.Join(dir, badName), []byte("x"), 0o644))
	s.Require().NoError(os.Rename(filepath.Join(dir, badName), filepath.Join(dir, badName+"2")))
	s.Equal([]string{badName + "2"}, dirNames(dir))
	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0])) // flush
	b, err := os.ReadFile(filepath.Join(e.src, filepath.Base(dir), badName+"2"))
	s.Require().NoError(err, "replayed under the exact name")
	s.Equal("x", string(b))
}
