//go:build linux || darwin

package commands

import (
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"

	"go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/pkg/client/grpc"

	"github.com/spf13/cobra"
)

// newLsCmd constructs the ls command with its own flag state (closure
// pattern), so ls and mount no longer share mutable package-level globals.
func newLsCmd() *cobra.Command {
	f := &authFlags{}
	tf := &rpcTimeoutFlags{}
	var serverAddr string
	cmd := &cobra.Command{
		Use:   "ls [user@host[:port]]",
		Short: "List the volumes a gMountie server exposes",
		Long: "Connect to a server and list its available volumes.\n\n" +
			"  gmountie ls admin@host:9449\n" +
			"  gmountie ls -s host:9449 -u admin\n" +
			"  gmountie ls -c client.yaml",
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runLs(cmd, args, f, tf, serverAddr)
		},
	}
	cmd.Flags().StringVarP(&serverAddr, "server", "s", "", "server address host:port (like mount -s)")
	addProfileFlag(cmd)
	addSetFlag(cmd)
	addAuthFlags(cmd, f)
	addCredentialsFlag(cmd)
	addRpcTimeoutFlags(cmd, tf)
	return cmd
}

func init() {
	rootCmd.AddCommand(newLsCmd())
}

func runLs(cmd *cobra.Command, args []string, f *authFlags, tf *rpcTimeoutFlags, serverAddr string) error {
	cfg, addr, err := resolveConnectConfig(cmd, args, f, tf, serverAddr)
	if err != nil {
		return err
	}

	// List over a PRE-SESSION VolumeService.List call (no session handshake) so
	// ls also works against a referral-only endpoint (a resolver that implements
	// only VolumeService and refers mounts to the data server).
	// The mTLS cert / basic-auth creds authenticate the per-RPC List call.
	names, err := grpc.ListVolumes(cfg)
	if err != nil {
		return remediate(err, addr, "", loginName(cfg))
	}
	renderVolumes(cmd.OutOrStdout(), names)
	return nil
}

// resolveConnectConfig builds the client config for a one-shot server query
// (ls, version <server>): profile or -c file, then the [user@]host[:port]
// argument, -s, a credential blob, auth and timeout flags, and --set
// overrides, in that order of precedence (last wins). It returns the config
// and the server's host:port.
func resolveConnectConfig(cmd *cobra.Command, args []string, f *authFlags, tf *rpcTimeoutFlags, serverAddr string) (*config.Config, string, error) {
	v, _, explicit, err := loadClientFile()
	if err != nil {
		return nil, "", err
	}
	if len(args) == 1 {
		// Listing needs no volume: ignore one that was pasted along.
		server, _, _ := strings.Cut(stripScheme(args[0]), "/")
		spec, err := parseServerSpec(server)
		if err != nil {
			return nil, "", err
		}
		if !explicit {
			v = forServer(v, spec.Host)
		}
		applyMountSpec(v, spec)
	}

	if cmd.Flags().Changed("server") {
		host, port, err := net.SplitHostPort(serverAddr)
		if err != nil {
			return nil, "", fmt.Errorf("invalid server address %q (want host:port): %w", serverAddr, err)
		}
		if !explicit && len(args) == 0 {
			v = forServer(v, host)
		}
		v.Set("server.address", host)
		v.Set("server.port", port)
	}

	// Apply a single-blob credential (--credentials / $GMOUNTIE_CREDENTIALS)
	// over the config file but under explicit flags, exactly as mount does. It
	// supplies the resolver endpoint + mTLS material + auth.type=mtls, so
	// `GMOUNTIE_CREDENTIALS=... gmountie ls` lists with no host arg and no -u
	// (mtls auth means resolveAuth skips the basic-auth username requirement).
	if _, err := applyCredentialToViper(v); err != nil {
		return nil, "", err
	}
	if err := resolveAuth(cmd, v, f); err != nil {
		return nil, "", err
	}
	applyRpcTimeoutFlags(cmd, v, tf)

	// Generic --set overrides win over the config file, env, and flags above.
	if err := applySetOverrides(v); err != nil {
		return nil, "", err
	}

	cfg, err := config.ParseConfig(v)
	if err != nil {
		return nil, "", fmt.Errorf("failed to parse config: %w", err)
	}
	if err := applyClientLogConfig(cfg); err != nil {
		return nil, "", err
	}
	addr := net.JoinHostPort(cfg.Server.Address, fmt.Sprintf("%d", cfg.Server.Port))
	return cfg, addr, nil
}

// printable returns name as it is, or quoted if it holds characters that could
// act on the terminal: the name comes from the server.
func printable(name string) string {
	if strings.ContainsFunc(name, func(r rune) bool { return !strconv.IsPrint(r) }) {
		return strconv.Quote(name)
	}
	return name
}

// renderVolumes prints one volume name per line, or a friendly note if empty.
func renderVolumes(out io.Writer, names []string) {
	if len(names) == 0 {
		_, _ = fmt.Fprintln(out, "no volumes available")
		return
	}
	for _, name := range names {
		_, _ = fmt.Fprintln(out, printable(name))
	}
}
