package commands

import (
	"fmt"
	"os"
	"os/exec"
)

// fuseDevice is a var so tests can substitute it.
var fuseDevice = "/dev/fuse"

// checkFUSE reports a missing FUSE installation in words; go-fuse says
// "fusermount: exec: executable file not found in $PATH".
func checkFUSE() error {
	if _, err := os.Stat(fuseDevice); os.IsNotExist(err) {
		return fmt.Errorf("%s does not exist: this system can't mount FUSE filesystems "+
			"(load the module with `sudo modprobe fuse`; a container needs --device /dev/fuse --cap-add SYS_ADMIN)", fuseDevice)
	}
	if os.Geteuid() == 0 {
		return nil // root mounts without the helper
	}
	for _, helper := range []string{"fusermount3", "fusermount"} {
		if _, err := exec.LookPath(helper); err == nil {
			return nil
		}
	}
	return fmt.Errorf("fusermount3 was not found: install FUSE 3 first " +
		"(Debian/Ubuntu: sudo apt install fuse3 — Fedora: sudo dnf install fuse3 — Arch: sudo pacman -S fuse3)")
}
