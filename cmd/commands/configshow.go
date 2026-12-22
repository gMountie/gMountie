package commands

import (
	"fmt"
	"os"
	"regexp"
	"strings"

	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

var (
	configShowFor       string
	configShowEffective bool
)

// secretKeys are the settings whose value is a secret. Public material (ca_pem,
// cert_pem) and references (token_file, password_file, password_command) stay
// visible.
var secretKeys = map[string]bool{"password_hash": true, "password": true, "key_pem": true, "token": true}

// commentedSecret matches a secret setting that was commented out, with the rest
// of the comment when its value is a block.
var commentedSecret = regexp.MustCompile(`(?is)\b(password_hash|password|key_pem|token)(["']?[ \t]*:[ \t]*)([|>].*|[^\n]+)`)

// redactConfigYAML replaces secret values with REDACTED (or <unset> when there is
// nothing to hide). It works on the parsed document, so no way of writing the
// value (inline, quoted, a block, a `{...}` map) can slip through.
func redactConfigYAML(in string) (string, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(in), &doc); err != nil {
		return "", fmt.Errorf("not valid YAML, so its secrets cannot be hidden: %w", err)
	}
	if len(doc.Content) == 0 {
		return "", nil
	}
	redactNode(&doc)
	var out strings.Builder
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return "", err
	}
	return out.String(), nil
}

func redactNode(n *yaml.Node) {
	for _, c := range []*string{&n.HeadComment, &n.LineComment, &n.FootComment} {
		*c = commentedSecret.ReplaceAllString(*c, "${1}${2}REDACTED")
	}
	for i, child := range n.Content {
		if n.Kind == yaml.MappingNode && i%2 == 1 && secretKeys[strings.ToLower(n.Content[i-1].Value)] {
			text := "REDACTED"
			if child.Kind == yaml.ScalarNode && (child.Value == "" || child.Tag == "!!null") {
				text = "<unset>"
			}
			if child.Kind == yaml.AliasNode {
				redactValue(child.Alias) // its anchor is printed elsewhere
			}
			*child = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: text}
			continue
		}
		redactNode(child)
	}
}

func redactValue(n *yaml.Node) {
	anchor := n.Anchor
	*n = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "REDACTED", Anchor: anchor}
}

var configCmd = &cobra.Command{
	Use:   "config",
	Short: "Inspect gMountie configuration",
}

var configShowCmd = &cobra.Command{
	Use:   "show",
	Short: "Print a gMountie config file with secrets redacted",
	Long: "Reads the config file (--config, or the default for --for) and prints it\n" +
		"verbatim with secrets redacted — so you can confirm which file gMountie\n" +
		"will load and what it contains. Fields you omit are not shown here; they\n" +
		"fall back to the documented defaults (see the client/server config docs).\n\n" +
		"Use --effective to instead print the resolved configuration (your file\n" +
		"merged with the built-in defaults and GMOUNTIE_* environment overrides),\n" +
		"so you can see every value gMountie will actually use. With --effective,\n" +
		"pass --for server to render a server config (it defaults to client).",
	RunE: runConfigShow,
}

func init() {
	configShowCmd.Flags().StringVar(&configShowFor, "for", "", "which config to show when no --config is given: server|client")
	configShowCmd.Flags().BoolVar(&configShowEffective, "effective", false, "print the resolved config (file + defaults + env), not the verbatim file")
	addProfileFlag(configShowCmd)
	configCmd.AddCommand(configShowCmd)
	rootCmd.AddCommand(configCmd)
}

// resolveConfigShowPath picks the config file to show: --profile, then
// --config, then the per-role default for --for.
func resolveConfigShowPath() (string, error) {
	profilePath, err := resolveProfilePath()
	if err != nil {
		return "", err
	}
	if profilePath != "" {
		return profilePath, nil
	}
	if configFile != "" {
		return configFile, nil
	}
	switch configShowFor {
	case "server":
		return commonconfig.GetDefaultConfigPath(commonconfig.DefaultServerConfigFileName), nil
	case "client", "":
		return commonconfig.GetDefaultConfigPath(commonconfig.DefaultClientConfigFileName), nil
	default:
		return "", fmt.Errorf("--for must be server or client, got %q", configShowFor)
	}
}

func runConfigShow(cmd *cobra.Command, _ []string) error {
	path, err := resolveConfigShowPath()
	if err != nil {
		return err
	}
	if configShowEffective {
		rendered, err := renderEffectiveConfig(path, configShowFor)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "# %s (effective: file + defaults + env)\n%s\n", path, rendered)
		return nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config %s: %w", path, err)
	}
	redacted, err := redactConfigYAML(string(data))
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "# %s\n%s\n", path, redacted)
	return nil
}
