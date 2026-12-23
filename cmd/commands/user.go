//go:build linux

package commands

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"

	"go.gmountie.dev/gmountie/pkg/common/config"
	serverConfig "go.gmountie.dev/gmountie/pkg/server/config"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

var userCmd = &cobra.Command{
	Use:   "user",
	Short: "Manage the users in the server config",
	Long: `Add, change or remove users in the server config file. Comments and the rest of
the file stay as they are. Run 'gmountie reload' to apply the change to a running
server.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
}

var userAddVolumes []string

var userAddCmd = &cobra.Command{
	Use:   "add <name> --volumes <volume>[,<volume>...]",
	Short: "Add a user",
	Example: `  gmountie user add alice --volumes shared,photos
  gmountie user add admin --volumes '*'      # every volume`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		name := args[0]
		if err := validateUsername(name); err != nil {
			return err
		}
		hash := ""
		check := func(u *userList) error {
			if u.find(name) != nil {
				return fmt.Errorf("user %q already exists; use `gmountie user passwd %s` to change the password", name, name)
			}
			if len(userAddVolumes) == 0 {
				return fmt.Errorf("say what %s may use with --volumes (volumes: %s; '*' for all)", name, strings.Join(u.volumes, ", "))
			}
			for _, v := range u.mapped {
				_, ok := v.Mapping.Users[name]
				if !ok && slices.Contains(userAddVolumes, v.Name) {
					return fmt.Errorf("volume %q gives each user their own uid and gid: first add %s to its mapping.users "+
						"in the config file, then run this command again", v.Name, name)
				}
			}
			return nil
		}
		return editUsers(cmd, func(u *userList) (err error) {
			if err := check(u); err != nil || !u.basic {
				return err
			}
			hash, err = readNewPasswordHash(cmd)
			return err
		}, func(u *userList) error {
			if err := check(u); err != nil {
				return err
			}
			return u.add(name, hash, userAddVolumes)
		})
	},
}

var userPasswdCmd = &cobra.Command{
	Use:   "passwd <name>",
	Short: "Change a user's password",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		var hash string
		return editUsers(cmd, func(u *userList) (err error) {
			if !u.basic {
				return errors.New("auth.type is mtls: users log in with a certificate and have no password")
			}
			if u.find(args[0]) == nil {
				return u.unknown(args[0])
			}
			hash, err = readNewPasswordHash(cmd)
			return err
		}, func(u *userList) error {
			if u.find(args[0]) == nil {
				return u.unknown(args[0])
			}
			return u.setHash(args[0], hash)
		})
	},
}

var userRemoveCmd = &cobra.Command{
	Use:     "remove <name>",
	Aliases: []string{"rm"},
	Short:   "Remove a user",
	Args:    cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return editUsers(cmd, nil, func(u *userList) error { return u.remove(args[0]) })
	},
}

var userListCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"ls"},
	Short:   "List the users and the volumes they may use",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cfg, err := serverConfig.ReloadFromFile(serverConfigPath())
		if err != nil {
			return err
		}
		auth, ok := cfg.Auth.(*serverConfig.BasicAuthConfig)
		if !ok {
			return fmt.Errorf("auth.type %s has no users", cfg.Auth.GetType())
		}
		w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(w, "USER\tVOLUMES")
		for _, u := range auth.Users {
			volumes := strings.Join(u.Volumes, ", ")
			switch {
			case u.Volumes == nil: // only valid with default_allow
				volumes = serverConfig.AllVolumes
			case volumes == "":
				volumes = "(none)"
			}
			_, _ = fmt.Fprintf(w, "%s\t%s\n", u.Username, volumes)
		}
		return w.Flush()
	},
}

func init() {
	userAddCmd.Flags().StringSliceVar(&userAddVolumes, "volumes", nil, "volumes the user may use, by name; '*' for all")
	userCmd.AddCommand(userAddCmd, userPasswdCmd, userRemoveCmd, userListCmd)
	rootCmd.AddCommand(userCmd)
}

// validateUsername refuses names that could not be used in a mount address.
func validateUsername(name string) error {
	if name == "" || strings.ContainsAny(name, ":/ \t\r\n") {
		return fmt.Errorf("invalid username %q: it must not be empty or contain spaces, ':' or '/'", name)
	}
	return nil
}

// editUsers applies edit to the server config file. prepare, if any, runs first
// on what the file holds now: it may refuse, and may take its time asking for a
// password. edit then gets the file as it is at that moment, so changes made
// meanwhile survive. The result is checked before it replaces the file, so a
// failed edit leaves the config as it was.
func editUsers(cmd *cobra.Command, prepare, edit func(*userList) error) error {
	path, err := filepath.EvalSymlinks(serverConfigPath())
	if err != nil {
		return err
	}
	if prepare != nil {
		users, err := readUserList(path)
		if err != nil {
			return err
		}
		if err := prepare(users); err != nil {
			return err
		}
	}
	unlock, err := lockFile(path)
	if err != nil {
		return err
	}
	defer unlock()
	users, err := readUserList(path)
	if err != nil {
		return err
	}
	if err := edit(users); err != nil {
		return err
	}
	doc := strings.Join(users.lines, "\n")
	if _, err := serverConfig.LoadConfigFromString(doc); err != nil {
		return fmt.Errorf("%s is unchanged, the edit would break it: %w", path, err)
	}
	if err := replaceFile(path, []byte(doc)); err != nil {
		return err
	}
	reload := "gmountie reload"
	if configFile != "" {
		reload += " -c " + configFile
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Updated %s. Run `%s` to apply it to a running server.\n", path, reload)
	return nil
}

func readUserList(path string) (*userList, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	users, err := parseUserList(string(data))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return users, nil
}

// lockFile keeps other `gmountie user` commands from editing path until the
// returned func is called. Each edit replaces the file, so a lock that was
// waited for may be on a file that is gone; then it is taken again.
func lockFile(path string) (unlock func(), err error) {
	for {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("lock %s: %w", path, err)
		}
		held, errHeld := f.Stat()
		now, errNow := os.Stat(path)
		if errHeld == nil && errNow == nil && os.SameFile(held, now) {
			return func() { _ = f.Close() }, nil
		}
		_ = f.Close()
		if err := errors.Join(errHeld, errNow); err != nil {
			return nil, err
		}
	}
}

// replaceFile writes data to path in one step, keeping its owner and mode.
func replaceFile(path string, data []byte) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }() // fails once renamed
	if st, ok := info.Sys().(*syscall.Stat_t); ok && (int(st.Uid) != os.Geteuid() || int(st.Gid) != os.Getegid()) {
		if err := tmp.Chown(int(st.Uid), int(st.Gid)); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("keep the owner of %s: %w", path, err)
		}
	}
	_, err = tmp.Write(data)
	err = errors.Join(err, tmp.Chmod(info.Mode().Perm()), tmp.Sync(), tmp.Close())
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// userList edits the auth.users list of a config as text, line by line, because
// writing it back through a YAML encoder would reformat the whole file.
type userList struct {
	lines   []string
	users   []*yaml.Node // the entries, in file order
	basic   bool
	volumes []string                     // the configured volume names
	mapped  []*serverConfig.VolumeConfig // those with a static mapping
}

var errByHand = errors.New("auth.users is written in a form this command cannot edit; please edit the file by hand")

func parseUserList(doc string) (*userList, error) {
	cfg, err := serverConfig.LoadConfigFromString(doc)
	if err != nil {
		return nil, err
	}
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
		return nil, err
	}
	if len(root.Content) == 0 {
		return nil, errByHand
	}
	list := mapValue(mapValue(root.Content[0], "auth"), "users")
	if list == nil || list.Kind != yaml.SequenceNode || list.Style&yaml.FlowStyle != 0 || len(list.Content) == 0 {
		return nil, errByHand
	}
	u := &userList{
		lines: strings.Split(doc, "\n"),
		users: list.Content,
		basic: cfg.Auth.GetType() == config.AuthConfigTypeBasic,
	}
	for _, v := range cfg.Volumes {
		u.volumes = append(u.volumes, v.Name)
		if v.Mapping.Mode == serverConfig.MappingModeStatic {
			u.mapped = append(u.mapped, v)
		}
	}
	for _, entry := range u.users {
		if entry.Kind != yaml.MappingNode || !strings.HasPrefix(strings.TrimSpace(u.lines[entry.Line-1]), "- ") {
			return nil, errByHand
		}
	}
	return u, nil
}

func (u *userList) unknown(name string) error {
	names := make([]string, 0, len(u.users))
	for _, entry := range u.users {
		if n := mapValue(entry, "username"); n != nil {
			names = append(names, n.Value)
		}
	}
	return fmt.Errorf("there is no user %q (users: %s)", name, strings.Join(names, ", "))
}

func (u *userList) find(name string) *yaml.Node {
	for _, entry := range u.users {
		if n := mapValue(entry, "username"); n != nil && n.Value == name {
			return entry
		}
	}
	return nil
}

func (u *userList) add(name, hash string, volumes []string) error {
	last := u.users[len(u.users)-1]
	first := u.lines[last.Line-1]
	indent := first[:strings.Index(first, "-")]
	entry := []string{indent + "- username: " + quoteYAML(name)}
	if hash != "" {
		entry = append(entry, indent+"  password_hash: "+quoteYAML(hash))
	}
	quoted := make([]string, len(volumes))
	for i, v := range volumes {
		quoted[i] = quoteYAML(v)
	}
	entry = append(entry, indent+"  volumes: ["+strings.Join(quoted, ", ")+"]")
	at := lastLine(last)
	u.lines = append(u.lines[:at:at], append(entry, u.lines[at:]...)...)
	return nil
}

func (u *userList) setHash(name, hash string) error {
	node := mapValue(u.find(name), "password_hash")
	if node == nil || node.Kind != yaml.ScalarNode {
		return errByHand
	}
	line := []rune(u.lines[node.Line-1])
	start, length := node.Column-1, len([]rune(node.Value))
	if node.Style&(yaml.SingleQuotedStyle|yaml.DoubleQuotedStyle) != 0 {
		length += 2
	}
	if start+length > len(line) || !strings.Contains(string(line[start:start+length]), node.Value) {
		return errByHand
	}
	u.lines[node.Line-1] = string(line[:start]) + quoteYAML(hash) + string(line[start+length:])
	return nil
}

func (u *userList) remove(name string) error {
	entry := u.find(name)
	if entry == nil {
		return u.unknown(name)
	}
	if len(u.users) == 1 {
		return fmt.Errorf("%s is the only user; add another one first", name)
	}
	u.lines = append(u.lines[:entry.Line-1:entry.Line-1], u.lines[lastLine(entry):]...)
	return nil
}

func mapValue(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if strings.EqualFold(node.Content[i].Value, key) {
			return node.Content[i+1]
		}
	}
	return nil
}

// lastLine is the 1-based line node ends on.
func lastLine(node *yaml.Node) int {
	last := node.Line
	for _, child := range node.Content {
		last = max(last, lastLine(child))
	}
	return last
}

func quoteYAML(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
