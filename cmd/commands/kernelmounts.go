//go:build linux || darwin

package commands

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// gmountieFSType is the kernel filesystem type of a gMountie FUSE mount.
const gmountieFSType = "fuse.gMountie"

// kernelGmountieMounts lists the mountpoints of every gMountie FUSE mount in
// the kernel mount table — including dead ones whose process exited (#273).
// Linux only (/proc/mounts); elsewhere it returns nil. A var so tests can
// substitute it.
var kernelGmountieMounts = func() []string {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	return parseGmountieMounts(f)
}

// parseGmountieMounts extracts gMountie mountpoints from /proc/mounts content.
// Fields are space-separated with spaces etc. octal-escaped (\040).
func parseGmountieMounts(r io.Reader) []string {
	var out []string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) < 3 || f[2] != gmountieFSType {
			continue
		}
		out = append(out, unescapeMountField(f[1]))
	}
	return out
}

// unescapeMountField decodes /proc/mounts octal escapes (\040 = space).
func unescapeMountField(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// mountHealth is how a mountpoint answers a stat.
type mountHealth int

const (
	mountAnswers  mountHealth = iota
	mountDeadConn             // ENOTCONN: the server process is gone
	mountHung                 // no answer within mountProbeTimeout
)

// probeMountHealth stats a mountpoint without hanging on it. A var so tests
// can substitute it.
var probeMountHealth = func(path string) mountHealth {
	_, err := probeStat(path)
	switch {
	case errors.Is(err, errMountHung):
		return mountHung
	case errors.Is(err, syscall.ENOTCONN):
		return mountDeadConn
	}
	return mountAnswers
}

// orphanedMounts returns the kernel gMountie mounts no live gMountie process
// owns AND that are dead (ENOTCONN) or hung (no answer): mountpoints left by a
// killed or crashed mount, or by a server that holds the connection but no
// longer answers. A live mount started under another config/state directory
// (another profile, a systemd unit, another user) has no record here but
// answers, so it is not reported.
func orphanedMounts(live []mountState, kernel []string) []mountState {
	owned := make(map[string]bool, len(live))
	for _, st := range live {
		owned[filepath.Clean(st.Mountpoint)] = true
	}
	var out []mountState
	for _, mp := range kernel {
		if owned[filepath.Clean(mp)] {
			continue
		}
		switch probeMountHealth(mp) {
		case mountDeadConn:
			out = append(out, mountState{Mountpoint: mp, Orphaned: true})
		case mountHung:
			out = append(out, mountState{Mountpoint: mp, Orphaned: true, Hung: true})
		}
	}
	return out
}
