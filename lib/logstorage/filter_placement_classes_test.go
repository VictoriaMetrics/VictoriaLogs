package logstorage

import (
	"testing"
	"time"
)

func TestFilterPlacementClasses(t *testing.T) {
	t.Parallel()

	columns := []column{
		{
			name:   "trace_id",
			values: []string{"a", "b", "", "", "c", "d", "", "e"},
		},
		{
			name:   "trace_id_idx",
			values: []string{"", "", "a", "b", "x", "", "", "f"},
		},
		{
			name:   "foo",
			values: []string{"0", "1", "2", "3", "4", "5", "6", "7"},
		},
	}

	getExpectedRowIdxs := func(classes ...uint64) []int {
		var rowIdxs []int
		for i := range columns[0].values {
			v := columns[0].values[i]
			if v == "" {
				v = columns[1].values[i]
			}
			class := GetPlacementClass(v, 3)
			for _, c := range classes {
				if class == c {
					rowIdxs = append(rowIdxs, i)
				}
			}
		}
		return rowIdxs
	}

	for _, classes := range [][]uint64{{0}, {1}, {2}, {0, 2}} {
		fp := newFilterPlacementClasses([]string{"trace_id", "trace_id_idx"}, 3, classes)
		testFilterMatchForColumns(t, columns, fp, "foo", getExpectedRowIdxs(classes...))
	}
}

func TestFilterPlacementClassesWithPlacement(t *testing.T) {
	t.Parallel()

	f := func(placement string, classes []uint64, isMatchExpected bool) {
		t.Helper()

		s := MustOpenStorage(t.TempDir(), &StorageConfig{
			Retention: time.Duration(100 * 365 * nsecsPerDay),
		})
		defer s.MustClose()

		tenantID := TenantID{
			AccountID: 123,
			ProjectID: 456,
		}
		lr := GetLogRows(nil, nil, nil, nil, "", placement)
		var values []string
		var timestamps []int64
		for i := range 10 {
			v := string(rune('a' + i))
			timestamp := int64(i) * 1e9
			lr.mustAdd(tenantID, timestamp, []Field{{Name: "trace_id", Value: v}})
			values = append(values, v)
			timestamps = append(timestamps, timestamp)
		}
		s.MustAddRows(lr)
		PutLogRows(lr)
		s.DebugFlush()

		// The placement classes for the given placement take precedence over the hashes of the stored values,
		// since they are used for skipping blocks without reading their values.
		fp := newFilterPlacementClasses([]string{"trace_id"}, 4, classes)
		if !isMatchExpected {
			values = []string{}
			timestamps = []int64{}
		}
		testFilterMatchForStorage(t, s, tenantID, fp, "trace_id", values, timestamps)
	}

	f("trace_id@1/2#1", []uint64{1, 3}, true)
	f("trace_id@1/2#1", []uint64{0, 2}, false)
	f("x,trace_id@1/2#0", []uint64{0, 2}, true)
	f("trace_id@1/8#5", []uint64{1}, true)
	f("trace_id@1/8#5", []uint64{3}, false)
}

func TestFilterPlacementClassesCalculatePlacementDecision(t *testing.T) {
	t.Parallel()

	fp := newFilterPlacementClasses([]string{"a"}, 4, []uint64{1, 3})

	f := func(placement string, decisionExpected placementDecision) {
		t.Helper()

		decision := fp.calculatePlacementDecision(placement)
		if decision != decisionExpected {
			t.Fatalf("unexpected decision for %q; got %d; want %d", placement, decision, decisionExpected)
		}
	}

	f("a@1/2#1", placementDecisionAll)
	f("a@1/2#0", placementDecisionNone)
	f("a@1/4#3", placementDecisionAll)
	f("a@1/4#2", placementDecisionNone)
	f("a@1/8#5", placementDecisionAll)
	f("a@1/3#0", placementDecisionMixed)
	f("x,a@1/2#1", placementDecisionAll)
	f("a@1/3#0,a@1/2#0", placementDecisionNone)
	f("b@1/2#1", placementDecisionMixed)
	f(PlacementUnknown, placementDecisionMixed)
	f("", placementDecisionMixed)
}
