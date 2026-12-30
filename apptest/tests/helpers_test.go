package tests

import (
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

// testSingleAndCluster runs f against single-node and cluster versions of VictoriaLogs.
func testSingleAndCluster(t *testing.T, f func(t *testing.T, sut *apptest.Vlinstance)) {
	t.Parallel()

	t.Run("single", func(t *testing.T) {
		tc := apptest.NewTestCase(t)
		defer tc.Stop()

		f(t, tc.MustStartDefaultVlsingle())
	})
	t.Run("cluster", func(t *testing.T) {
		tc := apptest.NewTestCase(t)
		defer tc.Stop()

		f(t, tc.MustStartDefaultVlcluster())
	})
}
