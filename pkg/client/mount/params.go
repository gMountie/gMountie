package mount

import (
	"context"
	"os"
	"strings"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/identity"
	"go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MountParams is the set of capabilities resolved ONCE, before the backend
// stack is built, from the existing Version + WhoAmI RPCs. Threading it as one
// value (rather than scattered positional args) fixes the old ordering bug
// where the backend was constructed before WhoAmI ran, and gives future layers
// a single place to read negotiated capabilities. No new wire surface.
type MountParams struct {
	MaxWriteBytes      int
	DefaultPermissions bool
	// OwnerUID/OwnerGID: the server-space identity new files are created as
	// (WhoAmI; the process ids on a raw-ids mount). The write cache stamps
	// deferred creates with it so they render like the server will make them.
	OwnerUID, OwnerGID uint32
}

// negotiateMountParams runs version negotiation and (unless rawIDs) WhoAmI,
// returning the resolved params and an optional IDRewriter. Soft-fails to
// configured/raw defaults when the server can't tell. It fails only when the
// server refuses the identity: every operation on such a mount would fail too.
func negotiateMountParams(client grpc.Client, fuseCfg *config.FUSEConfig, rawIDs bool, volume string) (MountParams, *identity.IDRewriter, error) {
	params := MountParams{
		MaxWriteBytes: negotiateMaxWriteBytes(client, fuseCfg),
		OwnerUID:      uint32(os.Getuid()),
		OwnerGID:      uint32(os.Getgid()),
	}
	if rawIDs {
		return params, nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), client.MetaTimeout())
	defer cancel()
	idResp, err := client.WhoAmI(ctx, volume)
	if status.Code(err) == codes.PermissionDenied {
		// "whoami:" is the mapping having no entry for this user; anything else
		// is the access rules, which the caller explains.
		if msg := status.Convert(err).Message(); strings.HasPrefix(msg, "whoami:") {
			return params, nil, errors.Errorf("the server has no identity for you on volume %q — "+
				"its admin needs to add you to the volume's mapping (%s)", volume, strings.TrimSpace(msg[len("whoami:"):]))
		}
		return params, nil, err
	}
	if err != nil {
		log.Log.Warn("WhoAmI failed, mounting with raw IDs", zap.String("volume", volume), zap.Error(err))
		return params, nil, nil
	}
	rewriter := identity.NewIDRewriter(identityFromProto(idResp), uint32(os.Getuid()), uint32(os.Getgid()))
	if id := identityFromProto(idResp); id != nil {
		params.OwnerUID, params.OwnerGID = id.Uid, id.Gid
	}
	params.DefaultPermissions = idResp.GetMappingMode() == mappingModeSquash
	return params, rewriter, nil
}

// warnIfReadOnly tells the user at mount time that the server will refuse
// writes at the top of the volume. The usual cause is a server running as root
// with no mapping, which acts as "nobody": reads work and the first copy fails.
func warnIfReadOnly(be backend.FileSystemBackend, volume string, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	const writeAndSearch = 3 // W_OK|X_OK
	if st := be.Access(ctx, "", writeAndSearch); st == proto.FsError_FS_EACCES || st == proto.FsError_FS_EPERM || st == proto.FsError_FS_EROFS {
		log.Log.Warn("you can read this volume, but not create files at its top level; "+
			"if that is not intended, the server's admin should check the folder's owner and the volume's mapping",
			zap.String("volume", volume))
	}
}
