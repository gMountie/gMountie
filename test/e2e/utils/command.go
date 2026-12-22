package utils

import (
	"context"
	"os/exec"
)

// CommandIn is exec.CommandContext with dir as the working directory, for a dir
// inside a mount that this same process serves. Never set Cmd.Dir there: Go
// suspends the calling thread until the child has changed directory and exec'd,
// the chdir waits for this process to answer FUSE requests, and a garbage
// collection starting in between waits for the suspended thread — a deadlock
// that hung the fs suite until its timeout. Here a shell changes directory
// after the exec.
func CommandIn(ctx context.Context, dir, name string, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, "sh", append([]string{"-c", `cd "$0" && exec "$@"`, dir, name}, args...)...)
}
