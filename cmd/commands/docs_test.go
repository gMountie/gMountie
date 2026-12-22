//go:build linux

package commands

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"

	"github.com/stretchr/testify/suite"
	"gopkg.in/yaml.v3"
)

// DocsSuite keeps the config examples people copy in step with the config the
// binary accepts.
type DocsSuite struct{ suite.Suite }

func TestDocsSuite(t *testing.T) { suite.Run(t, new(DocsSuite)) }

var (
	yamlFence  = regexp.MustCompile("(?s)```ya?ml[^\n]*\n(.*?)```")
	serverKeys = []string{"server", "auth", "volumes", "log"}
	clientKeys = []string{"server", "auth", "mount", "rpc", "fuse", "cache", "wal", "renew", "log"}
)

func (s *DocsSuite) TestConfigExamplesAreValid() {
	root := filepath.Join("..", "..")
	checked := 0
	for _, dir := range []string{"docs", "README.md", "deployments/compose"} {
		s.Require().NoError(filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			var blocks []string
			switch filepath.Ext(path) {
			case ".md", ".mdx":
				for _, m := range yamlFence.FindAllStringSubmatch(string(data), -1) {
					blocks = append(blocks, m[1])
				}
			case ".yaml":
				blocks = []string{string(data)}
			}
			for _, b := range blocks {
				if s.checkExample(path, b) {
					checked++
				}
			}
			return nil
		}))
	}
	s.Greater(checked, 20, "the examples were found")
}

// The recipes show files that ship in the repository: the copies must not drift.
func (s *DocsSuite) TestRecipesShowTheShippedFiles() {
	root := filepath.Join("..", "..")
	read := func(p string) string {
		b, err := os.ReadFile(filepath.Join(root, p))
		s.Require().NoError(err)
		return string(b)
	}
	systemd := read("docs/recipes/systemd.md")
	for _, f := range []string{"gmountie.service", "gmountie-mount@.service", "gmountie.env.example"} {
		s.Contains(systemd, read("packaging/systemd/"+f), f)
	}

	var shown, shipped any
	for _, m := range yamlFence.FindAllStringSubmatch(read("docs/recipes/docker.md"), -1) {
		if strings.Contains(m[1], "services:") {
			s.Require().NoError(yaml.Unmarshal([]byte(m[1]), &shown))
		}
	}
	s.Require().NoError(yaml.Unmarshal([]byte(read("deployments/compose/docker-compose.yaml")), &shipped))
	s.Equal(shipped, shown, "docker-compose.yaml")
}

// checkExample checks doc when it is a gMountie config, whole or partial.
func (s *DocsSuite) checkExample(path, doc string) bool {
	var top map[string]any
	if yaml.Unmarshal([]byte(doc), &top) != nil || len(top) == 0 {
		return false
	}
	within := func(keys []string) bool {
		for k := range top {
			if !slices.Contains(keys, k) {
				return false
			}
		}
		return true
	}
	isServer, isClient := within(serverKeys), within(clientKeys)
	if !isServer && !isClient {
		return false
	}
	var serverErr, clientErr error
	if isServer {
		serverErr = serverconfig.CheckFile(doc)
		if _, whole := top["volumes"]; whole && top["auth"] != nil {
			// The hashes are placeholders and cert paths vary; the rest must load.
			_, err := serverconfig.LoadConfigFromString(placeholderHash.ReplaceAllLiteralString(doc, "password_hash: '"+exampleHash+"'"))
			serverErr = err
		}
	}
	if isClient {
		clientErr = clientconfig.CheckFile(doc)
	}
	if (isServer && serverErr == nil) || (isClient && clientErr == nil) {
		return true
	}
	s.Failf("invalid config example", "%s\n%s\nas a server config: %v\nas a client config: %v", path, strings.TrimSpace(doc), serverErr, clientErr)
	return true
}

const exampleHash = "$argon2id$v=19$m=65536,t=3,p=4$AAAAAAAAAAAAAAAAAAAAAA$5u/nk9QnWzMnHQ7LHnzNBwZmJvH2tXG7dBbJGT7C7Ho"

var placeholderHash = regexp.MustCompile(`password_hash:[^\n#}]*`)
