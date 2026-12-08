package utils

import (
	"testing"

	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
)

func Must0(t testing.TB, err error) {
	if err != nil {
		log.Log.Error("Unexpected error", zap.Error(err))
		t.FailNow()
	}
}
