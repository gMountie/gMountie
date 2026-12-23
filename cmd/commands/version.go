//go:build linux || darwin

package commands

import (
	"io"

	"go.gmountie.dev/gmountie/pkg"
	"go.gmountie.dev/gmountie/pkg/client/grpc"

	"github.com/spf13/cobra"
)

// newVersionCmd prints this binary's build info and, when a server is named
// (the same target forms as ls), the server's too: client and server must run
// the same release.
func newVersionCmd() *cobra.Command {
	f := &authFlags{}
	tf := &rpcTimeoutFlags{}
	var serverAddr string
	cmd := &cobra.Command{
		Use:   "version [user@host[:port]]",
		Short: "Print the version of gMountie (and of a server)",
		Long: "Print this binary's version. Name a server, the same way as for ls, to\n" +
			"also print the version it runs:\n\n" +
			"  gmountie version\n" +
			"  gmountie version -P home\n" +
			"  gmountie version admin@host:9449",
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			out := cmd.OutOrStdout()
			if !wantsServerVersion(cmd, args) {
				printBuildInfo(out, "", pkg.GetBuildInfo())
				return nil
			}
			cfg, addr, err := resolveConnectConfig(cmd, args, f, tf, serverAddr)
			if err != nil {
				return err
			}
			reply, err := grpc.ServerVersion(cfg)
			if err != nil {
				return remediate(err, addr, "", loginName(cfg))
			}
			_, _ = io.WriteString(out, "Client:\n")
			printBuildInfo(out, "  ", pkg.GetBuildInfo())
			_, _ = io.WriteString(out, "Server ("+addr+"):\n")
			printBuildInfo(out, "  ", pkg.BuildInfo{
				Version: reply.GetVersion(), Commit: reply.GetCommit(), Date: reply.GetDate(),
			})
			return nil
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

// wantsServerVersion reports whether the invocation names a server: a target
// argument, -s, a profile, or a credential blob. A bare `gmountie version`
// stays offline.
func wantsServerVersion(cmd *cobra.Command, args []string) bool {
	if len(args) == 1 {
		return true
	}
	for _, name := range []string{"server", "profile", "credentials"} {
		if cmd.Flags().Changed(name) {
			return true
		}
	}
	return false
}

func printBuildInfo(out io.Writer, indent string, b pkg.BuildInfo) {
	_, _ = io.WriteString(out, indent+"Version: "+b.Version+"\n")
	_, _ = io.WriteString(out, indent+"Commit: "+b.Commit+"\n")
	_, _ = io.WriteString(out, indent+"Build Date: "+b.Date+"\n")
}

func init() {
	rootCmd.AddCommand(newVersionCmd())
}
