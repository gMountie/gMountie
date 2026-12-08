package io

import (
	"reflect"
	"runtime"

	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

type Middleware func(vfs.FileSystem) vfs.FileSystem

// GetName returns the name of the middleware.
func (m Middleware) GetName() string {
	return runtime.FuncForPC(reflect.ValueOf(m).Pointer()).Name()
}
