package controller

import (
	"context"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"

	"github.com/hanwen/go-fuse/v3/fuse"
)

// toProtoAttr maps a server-side FUSE Attr to the wire Attr, including the
// derived version. nil in -> nil out.
//
// id is the caller's resolved server-side identity, used to fill the hybrid
// Owner.user_name / Owner.group_name fields per §3.6:
//   - user_name is set IFF the file is owned by the caller (a.Uid == id.Uid);
//     we never leak other users' names through stat.
//   - group_name is set IFF the file's gid has a name in id.GroupNames AND the
//     caller is a member of that group (a.Gid is in id.Gids).
//
// A nil id (e.g. the call has no caller, StatFs nil-caller path) is safe:
// no names are filled and the wire shape is identical to the pre-1b-2 reply.
func toProtoAttr(a *fuse.Attr, id *service.Identity) *proto.Attr {
	if a == nil {
		return nil
	}
	owner := &proto.Owner{Uid: a.Uid, Gid: a.Gid}
	if id != nil {
		if a.Uid == id.Uid {
			owner.UserName = id.UserName
		}
		if name, ok := id.GroupNames[a.Gid]; ok && serverio.InGids(a.Gid, id.Gids) {
			owner.GroupName = name
		}
	}
	return &proto.Attr{
		Ino: a.Ino, Size: a.Size, Blocks: a.Blocks,
		Atime: a.Atime, Mtime: a.Mtime, Ctime: a.Ctime,
		Atimensec: a.Atimensec, Mtimensec: a.Mtimensec, Ctimensec: a.Ctimensec,
		Mode: a.Mode, Nlink: a.Nlink,
		Owner: owner,
		Rdev:  a.Rdev, Blksize: a.Blksize, Padding: a.Flags, // go-fuse 2.12 renamed the ABI padding word to Flags
		Version: serverio.VersionFromAttr(a),
	}
}

// versionAfter re-Stats path on fs and returns the freshness token for use in
// an Emit call. Returns 0 if GetAttr fails — the event still fires; the client
// falls back to GetAttrIfChanged.
func versionAfter(ctx context.Context, fs vfs.FileSystem, path string, caller *proto.Caller) uint64 {
	attr, st := fs.GetAttr(ctx, path, createCaller(caller))
	if st != fuse.OK || attr == nil {
		return 0
	}
	return serverio.VersionFromAttr(attr)
}

// CallerFromProto translates a wire *proto.Caller into the domain
// *service.Caller at the gRPC boundary, keeping the VolumeService interface
// decoupled from the generated wire type. A nil wire caller (or nil Owner)
// yields a zero identity.
func CallerFromProto(c *proto.Caller) *service.Caller {
	if c == nil {
		return nil
	}
	out := &service.Caller{Pid: c.GetPid()}
	if o := c.GetOwner(); o != nil {
		out.Uid, out.Gid = o.GetUid(), o.GetGid()
	}
	return out
}

// createCaller converts the wire caller to the FUSE caller the file system
// takes.
// A nil caller (or nil caller.Owner) is treated as uid/gid/pid = 0 — the
// downstream filesystem layer is responsible for rejecting requests that
// require a real caller identity (e.g. the assume-user middleware will fail
// authentication checks on uid 0 if the server isn't running as root).
func createCaller(caller *proto.Caller) *fuse.Caller {
	var uid, gid, pid uint32
	if caller != nil {
		pid = caller.Pid
		if caller.Owner != nil {
			uid = caller.Owner.Uid
			gid = caller.Owner.Gid
		}
	}
	return &fuse.Caller{
		Owner: fuse.Owner{Uid: uid, Gid: gid},
		Pid:   pid,
	}
}
