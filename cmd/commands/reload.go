//go:build linux

package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	serverConfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/ops"

	"github.com/spf13/cobra"
)

const reloadTimeout = 10 * time.Second

var reloadCmd = &cobra.Command{
	Use:   "reload",
	Short: "Apply changed users and access rules to the running server",
	Long: `Tell the server running on this machine to re-read its config file.

Users, passwords, volume grants and revoked certificates take effect at once,
without interrupting other clients. Whoever lost access or got a new password is
disconnected. Other changes need a restart; the command lists them.

A config file with a mistake is refused and changes nothing.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cfg, err := serverConfig.ReloadFromFile(serverConfigPath())
		if err != nil {
			return err
		}
		if reloadCheck {
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s can be reloaded\n", serverConfigPath())
			return nil
		}
		return requestReload(cmd, cfg.Server.Ops)
	},
}

// reloadCheck is the --check flag.
var reloadCheck bool

func init() {
	reloadCmd.Flags().BoolVar(&reloadCheck, "check", false, "only check that a reload would accept the config file")
	rootCmd.AddCommand(reloadCmd)
}

// sameFile reports whether two paths name one file.
func sameFile(a, b string) bool {
	ai, errA := os.Stat(a)
	bi, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(ai, bi)
}

func requestReload(cmd *cobra.Command, opsCfg serverConfig.OpsConfig) error {
	if (opsCfg.Auth.Type != "" && opsCfg.Auth.Type != serverConfig.DefaultOpsAuthType) || opsCfg.TLS.CertFile != "" {
		return errors.New("the ops endpoint (server.ops) needs credentials, which this command does not have; " +
			"send the server a SIGHUP instead, e.g. `systemctl reload gmountie`")
	}
	addr := opsCfg.Addr
	if host, port, err := net.SplitHostPort(addr); err == nil {
		if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
			addr = net.JoinHostPort("127.0.0.1", port)
		}
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), reloadTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/ops/acl/reload", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("no server answered on %s (server.ops.addr); is it running on this machine? %w", addr, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.Header.Get(ops.VersionHeader) == "" {
		return fmt.Errorf("what answered on %s (server.ops.addr) is not a server of this version. If the server was not "+
			"restarted after an upgrade, restart it. If another program uses that port, change server.ops.addr and restart, "+
			"or send the server a SIGHUP, e.g. `systemctl reload gmountie`", addr)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the server answered: %s", strings.TrimSpace(string(body)))
	}
	var res ops.ReloadResponse
	if err := json.Unmarshal(body, &res); err != nil {
		return fmt.Errorf("unexpected answer from %s: %w", addr, err)
	}
	if !sameFile(res.ConfigPath, serverConfigPath()) {
		return fmt.Errorf("the server on %s uses another config file, %s, and has reloaded that one; "+
			"%s is not in use there. If you run several servers, give each its own server.ops.addr",
			addr, res.ConfigPath, serverConfigPath())
	}
	out := cmd.OutOrStdout()
	_, _ = fmt.Fprintf(out, "Reloaded %s. Sessions ended: %d\n", res.ConfigPath, res.Reaped)
	if len(res.RestartRequired) > 0 {
		_, _ = fmt.Fprintf(out, "Restart the server to apply the changes to: %s\n", strings.Join(res.RestartRequired, ", "))
	}
	return nil
}
