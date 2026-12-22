package commands

// checkFUSE does nothing on macOS: the mount itself explains a missing macFUSE.
func checkFUSE() error { return nil }
