package logstorage

import (
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFilterApplyToBlockResultForIntColumns(t *testing.T) {
	t.Parallel()

	columns := []column{
		{
			name: "uint8",
			values: []string{
				"200", "205", "210", "211", "105", "219", "3", "6", "7", "8", "9",
			},
		},
		{
			name: "uint16",
			values: []string{
				"1200", "1205", "1210", "1211", "1105", "1219", "3", "6", "7", "8", "9",
			},
		},
		{
			name: "int64",
			values: []string{
				"-200", "205", "-210", "211", "-105", "219", "3", "6", "7", "8", "9",
			},
		},
	}

	f := func(qStr, fieldName string, expectedRowIdxs []int) {
		t.Helper()

		q, err := ParseQuery(qStr)
		if err != nil {
			t.Fatalf("unexpected error in ParseQuery(%q): %s", qStr, err)
		}

		// The filter must give the same results when applied to blockSearch and to blockResult.
		testFilterMatchForColumns(t, columns, q.f, fieldName, expectedRowIdxs)
		testFilterMatchForColumnsBlockResult(t, columns, q.f, fieldName, expectedRowIdxs)
	}

	for _, fieldName := range []string{"uint8", "uint16", "int64"} {
		// any value
		f(fieldName+`:*`, fieldName, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
		f(fieldName+`:i(*)`, fieldName, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10})

		// regexp
		f(fieldName+`:~"1[01]$"`, fieldName, []int{2, 3})
		f(fieldName+`:~"05$"`, fieldName, []int{1, 4})

		// substring
		f(fieldName+`:*21*`, fieldName, []int{2, 3, 5})

		// phrase
		f(fieldName+`:3`, fieldName, []int{6})
	}

	// prefix and substring with a minus sign
	f(`int64:"-"*`, "int64", []int{0, 2, 4})
	f(`int64:*"-"*`, "int64", []int{0, 2, 4})
	f(`int64:"-21"*`, "int64", []int{2})

	// regexp anchored at the start
	f(`uint8:~"^21"`, "uint8", []int{2, 3, 5})

	// string range
	f(`uint8:string_range(21, 3)`, "uint8", []int{2, 3, 5})
	f(`uint16:string_range(1205, 1211)`, "uint16", []int{1, 2})
}

func testFilterMatchForColumnsBlockResult(t *testing.T, columns []column, f filter, neededColumnName string, expectedRowIdxs []int) {
	t.Helper()

	cfg := &StorageConfig{
		Retention: time.Duration(100 * 365 * nsecsPerDay),
	}
	s := MustOpenStorage(t.TempDir(), cfg)
	defer s.MustClose()

	tenantID := TenantID{
		AccountID: 123,
		ProjectID: 456,
	}
	generateRowsFromColumns(s, tenantID, columns)

	var values []string
	for _, c := range columns {
		if c.name == neededColumnName {
			values = c.values
			break
		}
	}
	expectedValues := make([]string, len(expectedRowIdxs))
	expectedTimestamps := make([]int64, len(expectedRowIdxs))
	for i, idx := range expectedRowIdxs {
		expectedValues[i] = values[idx]
		expectedTimestamps[i] = int64(idx) * 1e9
	}

	type result struct {
		value     string
		timestamp int64
	}
	var resultsMu sync.Mutex
	var results []result

	// Select all the rows and then apply the filter to the blockResult in the same way as `stats ... if (filter)` does.
	sso := newTestStorageSearchOptions([]TenantID{tenantID}, &filterNoop{}, []string{neededColumnName, "_time"})
	qs := &QueryStats{}
	s.searchParallel(3, sso, qs, nil, func(_ uint, br *blockResult) {
		bm := getBitmap(br.rowsLen)
		defer putBitmap(bm)
		bm.setBits()
		f.applyToBlockResult(br, bm)

		c := br.getColumnByName(neededColumnName)
		vs := c.getValues(br)
		timestamps := br.getTimestamps()

		resultsMu.Lock()
		bm.forEachSetBitReadonly(func(idx int) {
			results = append(results, result{
				value:     strings.Clone(vs[idx]),
				timestamp: timestamps[idx],
			})
		})
		resultsMu.Unlock()
	})

	sort.Slice(results, func(i, j int) bool {
		return results[i].timestamp < results[j].timestamp
	})
	timestamps := make([]int64, len(results))
	gotValues := make([]string, len(results))
	for i, r := range results {
		timestamps[i] = r.timestamp
		gotValues[i] = r.value
	}

	if !reflect.DeepEqual(timestamps, expectedTimestamps) {
		t.Fatalf("unexpected timestamps for blockResult;\ngot\n%d\nwant\n%d", timestamps, expectedTimestamps)
	}
	if !reflect.DeepEqual(gotValues, expectedValues) {
		t.Fatalf("unexpected values for blockResult;\ngot\n%q\nwant\n%q", gotValues, expectedValues)
	}
}
