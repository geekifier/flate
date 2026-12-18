package sourceref_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_EmittedSourceDispatchedAfterInclusion(t *testing.T) {
	harness.Open(t, "emitted-source-wake", "reported").Check(t)
}
