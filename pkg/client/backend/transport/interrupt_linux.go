package transport

import (
	"context"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/hanwen/go-fuse/v3/fuse"
)

// quitSignals are the signals that mean "stop waiting", whether the program
// handles them or not. Others (a resized terminal, an exited child, a timer)
// also make the kernel interrupt the op, but nobody wants it to fail for them.
var quitSignals = func() (mask uint64) {
	for _, s := range []syscall.Signal{syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGKILL} {
		mask |= 1 << (uint(s) - 1)
	}
	return mask
}()

// callerWantsOut reports whether the process whose op was interrupted has a
// quit signal pending. If that can't be read, the interrupt is believed.
func callerWantsOut(ctx context.Context) bool {
	c, ok := fuse.FromContext(ctx)
	if !ok || c.Pid == 0 {
		return true
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(int(c.Pid)) + "/status")
	if err != nil {
		return true
	}
	return quitPending(string(b))
}

// callerExiting reports whether the process has started to exit (PF_EXITING in
// the flags field of /proc/<pid>/stat).
func callerExiting(ctx context.Context) bool {
	c, ok := fuse.FromContext(ctx)
	if !ok || c.Pid == 0 {
		return false
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(int(c.Pid)) + "/stat")
	return err == nil && exiting(string(b))
}

func exiting(stat string) bool {
	const pfExiting = 0x4
	// The name may hold spaces and parentheses: count the fields after it.
	f := strings.Fields(stat[strings.LastIndexByte(stat, ')')+1:])
	if len(f) < 7 {
		return false
	}
	flags, err := strconv.ParseUint(f[6], 10, 64)
	return err == nil && flags&pfExiting != 0
}

// quitPending reads the pending signals out of a /proc/<pid>/status.
func quitPending(status string) bool {
	var pending, blocked uint64
	found := false
	for line := range strings.Lines(status) {
		key, val, _ := strings.Cut(line, ":")
		if key != "SigPnd" && key != "ShdPnd" && key != "SigBlk" {
			continue
		}
		mask, err := strconv.ParseUint(strings.TrimSpace(val), 16, 64)
		if err != nil {
			return true
		}
		found = true
		if key == "SigBlk" {
			blocked = mask
		} else {
			pending |= mask
		}
	}
	return !found || pending&^blocked&quitSignals != 0
}
