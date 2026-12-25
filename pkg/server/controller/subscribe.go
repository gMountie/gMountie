package controller

import (
	"context"
	"path"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/vfs"

	"github.com/hanwen/go-fuse/v3/fuse"
	"golang.org/x/sys/unix"
)

// Subscribe is the server-streaming RPC for cache-invalidation push.
// One stream per (client connection, volume); the controller subscribes
// to the local EventBus, filters each event by the principal's per-path
// access, and forwards survivors to the stream until ctx cancels or send
// fails. The per-path filter matters: a
// subscriber must not learn the existence of paths it cannot stat.
func (r *RpcServerImpl) Subscribe(request *proto.SubscribeRequest, stream proto.RpcFs_SubscribeServer) error {
	// Bind the principal ONCE for the lifetime of the stream. The handler
	// is a long-lived goroutine without per-op ctx; identity-refresh-on-
	// resume is deferred. BindIdentity also validates the volume.
	ctx := stream.Context()
	sess, closed, err := openStream(ctx, r.sessions, sessionIDFromContext(ctx))
	if err != nil {
		return err
	}
	defer closed()
	boundFS, _, err := r.fsService.BindIdentity(ctx, request.Volume, CallerFromProto(request.Caller))
	if err != nil {
		return err
	}
	if r.metrics != nil {
		r.metrics.SubscribeSubscribersInc(request.Volume)
		defer r.metrics.SubscribeSubscribersDec(request.Volume)
	}
	// Bind the subscriber to its client session so the bus can skip echoing the
	// client its own mutations (Event.OriginSession).
	events, busDone, cancel := r.bus.Subscribe(request.Volume, sess.ID())
	defer cancel()
	// Immediate heartbeat: the subscription is registered, so every mutation
	// from here on will be delivered. Telling the client now (instead of at
	// the next periodic tick, up to subscribe_heartbeat_interval later) starts
	// its live trust epoch right away, so entries it caches after mount don't
	// each need a revalidation once the first periodic heartbeat arrives.
	if err := stream.Send(&proto.SubscribeEvent{Kind: proto.SubscribeEvent_HEARTBEAT}); err != nil {
		return err
	}
	fctx := createCaller(request.Caller)
	for {
		select {
		case <-ctx.Done():
			return nil // an unmount, not an error
		case <-busDone:
			// Subscription ended on the bus side (bus Close or a backpressure
			// overflow drop). The event channel is never closed — done is the
			// termination signal (SS-M1).
			return nil
		case <-sess.Done():
			return errSessionEnded
		case ev := <-events:
			// A reload may have taken this volume from the user while the
			// session goes on for another one.
			if err := r.fsService.PrincipalCanAccess(ctx, request.Volume); err != nil {
				return err
			}
			if !accessibleToPrincipal(ctx, boundFS, ev, fctx) {
				continue
			}
			if err := stream.Send(toPBEvent(ev)); err != nil {
				return err
			}
		}
	}
}

// accessibleToPrincipal reports whether the bound principal can see the
// event's path(s). Heartbeats carry no path and always pass. Rename
// requires access to BOTH sides — otherwise we'd leak that a rename
// happened between two paths the subscriber can't see, or expose a
// partially-visible rename whose semantics they couldn't reconstruct.
//
// Every path is checked as "could the principal look up names in its parent
// directory" (X_OK on the parent, which the kernel checks on every component
// down to it) — exactly what an lstat of the name needs. Checking the leaf
// itself failed whenever it could not be resolved: a delete or the old side
// of a rename (gone), and a dangling symlink (access() follows links) — those
// events were dropped, so peers kept serving the removed entry, or a stale
// negative one for a new symlink, until their TTL expired.
func accessibleToPrincipal(ctx context.Context, boundFS vfs.FileSystem, ev serverio.Event, fctx *fuse.Caller) bool {
	switch ev.Kind {
	case serverio.KindHeartbeat:
		return true
	case serverio.KindDeleted:
		return canLookupIn(ctx, boundFS, parentDir(ev.Path), fctx)
	case serverio.KindRenamed:
		if !canLookupIn(ctx, boundFS, parentDir(ev.Path), fctx) {
			return false
		}
		if ev.NewPath != "" && !canLookupIn(ctx, boundFS, parentDir(ev.NewPath), fctx) {
			return false
		}
		return true
	default:
		return canLookupIn(ctx, boundFS, parentDir(ev.Path), fctx)
	}
}

// canLookupIn reports whether the principal may resolve names inside dir.
func canLookupIn(ctx context.Context, boundFS vfs.FileSystem, dir string, fctx *fuse.Caller) bool {
	return boundFS.Access(ctx, dir, unix.X_OK, fctx) == fuse.OK
}

// parentDir returns the volume-relative parent of p ("" for a top-level
// entry, i.e. the volume root), matching the path convention events use.
func parentDir(p string) string {
	d := path.Dir(p)
	if d == "." {
		return ""
	}
	return d
}

func toPBEvent(ev serverio.Event) *proto.SubscribeEvent {
	pb := &proto.SubscribeEvent{
		Path:       ev.Path,
		NewPath:    ev.NewPath,
		NewVersion: ev.NewVersion,
		Ino:        ev.File.Ino,
		Generation: ev.File.Generation,
	}
	switch ev.Kind {
	case serverio.KindMutated:
		pb.Kind = proto.SubscribeEvent_MUTATED
	case serverio.KindDeleted:
		pb.Kind = proto.SubscribeEvent_DELETED
	case serverio.KindRenamed:
		pb.Kind = proto.SubscribeEvent_RENAMED
	case serverio.KindHeartbeat:
		pb.Kind = proto.SubscribeEvent_HEARTBEAT
	default:
		pb.Kind = proto.SubscribeEvent_KIND_UNSPECIFIED
	}
	return pb
}
