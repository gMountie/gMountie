package mount

// goFuseMacFUSEOptions returns the macFUSE mount options as bare strings for
// go-fuse's MountOptions.Options (it joins them as a single -o list and adds
// -o iosize=MaxWrite itself in mount_darwin.go). "local" makes Finder show a
// browsable volume (fixes "terminal sees files, Finder doesn't"); "volname"
// names it.
//
// The last option toggles macOS xattr handling (see config.DefaultFUSEAutoXAttr):
//   - autoXattr false (default): "noappledouble" — suppresses ._*/.DS_Store
//     chatter and routes xattrs server-side. Finder copies work here because
//     the client translates macOS SETXATTR flags to Linux ones (see
//     gofuse/applexattr.go); without that, Finder's FinderInfo write carries
//     XATTR_NODEFAULT and the server rejects it with EINVAL → "error -50".
//   - autoXattr true: "auto_xattr" — macFUSE stores all xattrs in ._ AppleDouble
//     files at the kernel layer (bindfs-style), for ._-reading interop only.
func goFuseMacFUSEOptions(volume string, autoXattr bool) []string {
	appleXattr := "noappledouble"
	if autoXattr {
		appleXattr = "auto_xattr"
	}
	return []string{"volname=" + volume, "local", appleXattr}
}
