package commands

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

const defaultServerPort = 9449

// mountSpec is the parsed form of [user@]host[:port]/volume.
type mountSpec struct {
	Username string
	Host     string
	Port     int
	Volume   string
}

const mountSpecExample = `expected [user@]host[:port]/volume, e.g. admin@host:9449/shared`

// parseMountSpec parses the sshfs-style shorthand "[user@]host[:port]/volume".
// Port defaults to 9449. Host and volume are required. An IPv6 host is written
// in brackets: [::1]:9449/shared.
func parseMountSpec(s string) (mountSpec, error) {
	server, volume, found := strings.Cut(stripScheme(s), "/")
	spec, err := parseServerSpec(server)
	if err != nil {
		return spec, err
	}
	if !found {
		return spec, fmt.Errorf("missing '/volume'; %s", mountSpecExample)
	}
	spec.Volume = strings.TrimSuffix(volume, "/")
	if spec.Volume == "" {
		return spec, fmt.Errorf("empty volume after '/'; %s", mountSpecExample)
	}
	return spec, nil
}

// stripScheme drops a URL scheme: people paste https://host/volume.
func stripScheme(s string) string {
	if _, rest, ok := strings.Cut(s, "://"); ok {
		return rest
	}
	return s
}

// parseServerSpec parses the "[user@]host[:port]" part of a mount spec.
func parseServerSpec(s string) (mountSpec, error) {
	spec := mountSpec{Port: defaultServerPort}
	hostport := s
	// The last '@': a username may itself be an e-mail address.
	if at := strings.LastIndexByte(s, '@'); at >= 0 {
		spec.Username, hostport = s[:at], s[at+1:]
		if spec.Username == "" {
			return spec, fmt.Errorf("empty username before '@'; %s", mountSpecExample)
		}
		if user, _, ok := strings.Cut(spec.Username, ":"); ok {
			// Not echoed: the rest is most likely a password.
			return spec, fmt.Errorf("a password does not belong in the address (it would show up in the process list): "+
				"use %s@%s/... and type it when asked, or set %s", user, hostport, passwordEnvVar)
		}
	}

	var (
		portStr string
		hasPort bool
	)
	switch {
	case strings.HasPrefix(hostport, "["):
		host, rest, ok := strings.Cut(hostport[1:], "]")
		if !ok || (rest != "" && !strings.HasPrefix(rest, ":")) || net.ParseIP(host) == nil {
			return spec, fmt.Errorf("invalid IPv6 address %q, write it as [::1] or [::1]:9449; %s", hostport, mountSpecExample)
		}
		spec.Host = host
		portStr, hasPort = strings.CutPrefix(rest, ":")
	case strings.Count(hostport, ":") > 1:
		return spec, fmt.Errorf("write an IPv6 address in brackets, e.g. [::1]:9449; %s", mountSpecExample)
	default:
		spec.Host, portStr, hasPort = strings.Cut(hostport, ":")
	}
	if spec.Host == "" {
		return spec, fmt.Errorf("missing host; %s", mountSpecExample)
	}
	if hasPort {
		p, err := strconv.Atoi(portStr)
		if err != nil || p < 1 || p > 65535 {
			return spec, fmt.Errorf("invalid port %q; %s", portStr, mountSpecExample)
		}
		spec.Port = p
	}
	return spec, nil
}
