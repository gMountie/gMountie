//go:build !linux

package transport

import "context"

// callerWantsOut: which signal interrupted the op is only known on Linux.
func callerWantsOut(context.Context) bool { return true }

// callerExiting: only known on Linux.
func callerExiting(context.Context) bool { return false }
