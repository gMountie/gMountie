package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// CheckYAML checks a config document against the struct type it is meant for:
// every key must exist and every value must have the right shape. Viper drops
// what it does not recognise, so a misspelt `volumes:` in an access rule used to
// remove the restriction instead of failing. All problems are reported at once,
// each with its line.
//
// Keys come from `mapstructure` tags, or the lowercased field name, and match
// case-insensitively, as in viper.
func CheckYAML(doc string, schema reflect.Type) error {
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(doc), &root); err != nil {
		return err
	}
	if len(root.Content) == 0 {
		return nil // empty document: validation reports what is missing
	}
	c := &yamlChecker{}
	c.check(root.Content[0], schema, "")
	if len(c.problems) == 0 {
		return nil
	}
	return fmt.Errorf("config error:\n  - %s", strings.Join(c.problems, "\n  - "))
}

// CheckEnv checks the environment variables that override single settings, the
// way CheckYAML checks the file: `GMOUNTIE_SERVER_METRICS=yes` used to mean
// false. lookup is os.LookupEnv; empty variables count as unset, as in viper.
func CheckEnv(schema reflect.Type, lookup func(string) (string, bool)) error {
	c := &yamlChecker{}
	c.checkEnv(schema, "", lookup)
	if len(c.problems) == 0 {
		return nil
	}
	sort.Strings(c.problems)
	return fmt.Errorf("environment error:\n  - %s", strings.Join(c.problems, "\n  - "))
}

func (c *yamlChecker) checkEnv(t reflect.Type, path string, lookup func(string) (string, bool)) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		fields := map[string]reflect.Type{}
		collectFields(t, fields)
		for key, ft := range fields {
			c.checkEnv(ft, joinPath(path, key), lookup)
		}
	case reflect.Slice, reflect.Map: // only the file can set these
	default:
		name := EnvironmentPrefix + "_" + strings.ToUpper(strings.ReplaceAll(path, ".", "_"))
		value, ok := lookup(name)
		if !ok || value == "" {
			return
		}
		env := &yamlChecker{env: name}
		env.checkScalar(&yaml.Node{Kind: yaml.ScalarNode, Value: value}, t, path)
		c.problems = append(c.problems, env.problems...)
	}
}

type yamlChecker struct {
	problems []string
	env      string // the variable being checked, instead of a file
}

func (c *yamlChecker) add(n *yaml.Node, path, format string, args ...any) {
	if c.env != "" {
		c.problems = append(c.problems, c.env+" "+fmt.Sprintf(format, args...))
		return
	}
	where := path
	if where == "" {
		where = "the config"
	}
	c.problems = append(c.problems, fmt.Sprintf("line %d: %s %s", n.Line, where, fmt.Sprintf(format, args...)))
}

var durationType = reflect.TypeFor[time.Duration]()

func (c *yamlChecker) check(n *yaml.Node, t reflect.Type, path string) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	if n.Kind == yaml.ScalarNode && n.Tag == "!!null" {
		return // an empty value is an unset one
	}
	switch t.Kind() {
	case reflect.Struct:
		c.checkStruct(n, t, path)
	case reflect.Slice:
		if n.Kind != yaml.SequenceNode {
			c.add(n, path, "must be a list")
			return
		}
		for i, e := range n.Content {
			p := fmt.Sprintf("%s[%d]", path, i)
			if e.Kind == yaml.ScalarNode && e.Tag == "!!null" {
				c.add(e, p, "is an empty list entry")
				continue
			}
			c.check(e, t.Elem(), p)
		}
	case reflect.Map:
		if n.Kind != yaml.MappingNode {
			c.add(n, path, "must be a set of `name: value` entries")
			return
		}
		for i := 0; i+1 < len(n.Content); i += 2 {
			c.check(n.Content[i+1], t.Elem(), joinPath(path, n.Content[i].Value))
		}
	default:
		c.checkScalar(n, t, path)
	}
}

func (c *yamlChecker) checkStruct(n *yaml.Node, t reflect.Type, path string) {
	if n.Kind != yaml.MappingNode {
		c.add(n, path, "must be a section with its own settings")
		return
	}
	fields := map[string]reflect.Type{}
	collectFields(t, fields)
	for i := 0; i+1 < len(n.Content); i += 2 {
		key, val := n.Content[i], n.Content[i+1]
		if key.Tag == "!!merge" {
			c.check(val, t, path)
			continue
		}
		ft, ok := fields[strings.ToLower(key.Value)]
		if !ok {
			c.add(key, joinPath(path, key.Value), "is not a known setting%s", hint(key.Value, fields))
			continue
		}
		c.check(val, ft, joinPath(path, key.Value))
	}
}

func (c *yamlChecker) checkScalar(n *yaml.Node, t reflect.Type, path string) {
	if n.Kind != yaml.ScalarNode {
		c.add(n, path, "must be a single value")
		return
	}
	switch {
	case t == durationType:
		if _, err := time.ParseDuration(n.Value); err != nil {
			c.add(n, path, "must be a duration with a unit, such as 30s or 5m (got %q)", n.Value)
		}
	case t.Kind() == reflect.Bool:
		if _, err := strconv.ParseBool(n.Value); err != nil {
			c.add(n, path, "must be true or false (got %q)", n.Value)
		}
	case t.Kind() >= reflect.Int && t.Kind() <= reflect.Int64:
		if _, err := strconv.ParseInt(n.Value, 0, 64); err != nil {
			c.add(n, path, "must be a whole number%s (got %q)", bytesNote(path), n.Value)
		}
	case t.Kind() >= reflect.Uint && t.Kind() <= reflect.Uint64:
		if _, err := strconv.ParseUint(n.Value, 0, t.Bits()); err != nil {
			c.add(n, path, "must be a whole number, zero or more%s (got %q)", bytesNote(path), n.Value)
		}
	}
}

func bytesNote(path string) string {
	if strings.HasSuffix(path, "_bytes") || strings.HasSuffix(path, "_message_size") {
		return " of bytes, without a unit"
	}
	return ""
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// collectFields maps the config key of each field of struct type t to its type.
func collectFields(t reflect.Type, out map[string]reflect.Type) {
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Anonymous {
			ft := f.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				collectFields(ft, out)
				continue
			}
		}
		if key, ok := fieldKey(f); ok {
			out[key] = f.Type
		}
	}
}

// fieldKey returns the config key of a named struct field.
func fieldKey(f reflect.StructField) (string, bool) {
	if f.PkgPath != "" {
		return "", false
	}
	tag := strings.Split(f.Tag.Get("mapstructure"), ",")[0]
	switch tag {
	case "-":
		return "", false
	case "":
		return strings.ToLower(f.Name), true
	default:
		return tag, true
	}
}

// hint names the closest known key, or lists them all.
func hint(key string, fields map[string]reflect.Type) string {
	key = strings.ToLower(key)
	if key == "password" {
		if _, ok := fields["password_hash"]; ok {
			return "; use password_hash with the output of `gmountie genpass`"
		}
	}
	best, bestDist := "", 3
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	squeeze := func(s string) string { return strings.NewReplacer("_", "", "-", "").Replace(s) }
	for _, name := range names {
		if d := editDistance(squeeze(key), squeeze(name)); d < bestDist && d < len(key) {
			best, bestDist = name, d
		}
	}
	if best != "" {
		return fmt.Sprintf("; did you mean %q?", best)
	}
	return " (known here: " + strings.Join(names, ", ") + ")"
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := range len(a) {
		cur := make([]int, len(b)+1)
		cur[0] = i + 1
		for j := range len(b) {
			cost := 1
			if a[i] == b[j] {
				cost = 0
			}
			cur[j+1] = min(prev[j]+cost, prev[j+1]+1, cur[j]+1)
		}
		prev = cur
	}
	return prev[len(b)]
}

// pathKeys are the settings, besides every `*_file`, that hold a local path.
var pathKeys = []string{"path", "known_hosts_path"}

// ExpandHomePaths replaces a leading `~/` in every path setting of the config
// struct cfg points to. YAML gets no shell expansion, so `path: ~/data` meant a
// directory named "~".
func ExpandHomePaths(cfg any) { expandHome(reflect.ValueOf(cfg), "") }

func expandHome(v reflect.Value, key string) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			expandHome(v.Elem(), key)
		}
	case reflect.Slice:
		for i := range v.Len() {
			expandHome(v.Index(i), "")
		}
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if f.Anonymous {
				expandHome(v.Field(i), "")
			} else if k, ok := fieldKey(f); ok {
				expandHome(v.Field(i), k)
			}
		}
	case reflect.String:
		if v.CanSet() && (strings.HasSuffix(key, "_file") || slices.Contains(pathKeys, key)) {
			v.SetString(ExpandHome(v.String()))
		}
	}
}

// ExpandHome replaces a leading `~/` (or a lone `~`) with the home directory.
func ExpandHome(path string) string {
	if path != "~" && !strings.HasPrefix(path, "~/") {
		return path
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return path
	}
	return filepath.Join(home, strings.TrimPrefix(path, "~"))
}

// ValidateVolumeName rejects names that cannot be used safely: a volume name
// becomes part of a mount spec (user@host/volume) and of local file names on the
// client.
func ValidateVolumeName(name string) error {
	switch {
	case name == "" || name == "." || name == ".." || name == "*":
		return fmt.Errorf("invalid volume name %q", name)
	case len(name) > 200:
		return fmt.Errorf("invalid volume name %q...: longer than 200 bytes", name[:40])
	}
	for _, r := range name {
		if r == '/' || r == '\\' || r < ' ' || r == 0x7f {
			return fmt.Errorf("invalid volume name %q: it may not contain slashes or control characters", name)
		}
	}
	return nil
}
