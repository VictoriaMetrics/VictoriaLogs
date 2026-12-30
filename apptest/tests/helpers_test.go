package tests

import (
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

// startVlinstance starts single-node or cluster VictoriaLogs.
//
// storageFlags returns the flags for the given storage node and may be nil.
type startVlinstance func(instance string, storageFlags func(node int) []string) *apptest.Vlinstance

// testSingleAndCluster runs f against single-node and cluster versions of VictoriaLogs.
func testSingleAndCluster(t *testing.T, f func(t *testing.T, sut *apptest.Vlinstance)) {
	testSingleAndClusterWithStart(t, func(t *testing.T, _ *apptest.TestCase, start startVlinstance) {
		f(t, start("vlinstance", nil))
	})
}

// testSingleAndClusterWithStart runs f against single-node and cluster versions of VictoriaLogs.
//
// Use it instead of testSingleAndCluster if the test needs to start or restart instances with custom flags.
func testSingleAndClusterWithStart(t *testing.T, f func(t *testing.T, tc *apptest.TestCase, start startVlinstance)) {
	t.Parallel()

	t.Run("single", func(t *testing.T) {
		tc := apptest.NewTestCase(t)
		defer tc.Stop()

		f(t, tc, func(instance string, storageFlags func(node int) []string) *apptest.Vlinstance {
			var flags []string
			if storageFlags != nil {
				flags = storageFlags(0)
			}
			return tc.MustStartVlsingle(instance, flags)
		})
	})
	t.Run("cluster", func(t *testing.T) {
		tc := apptest.NewTestCase(t)
		defer tc.Stop()

		f(t, tc, tc.MustStartVlcluster)
	})
}
