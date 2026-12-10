package tests

import (
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

// TestVlsingleQueryLimit_Success verifies that /select/logsql/query returns the logs selected by limit, offset and sort_direction query args.
func TestVlsingleQueryLimit_Success(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()
	sut := tc.MustStartDefaultVlsingle()

	// The logs are sorted by _time in ascending order. They span two days, which are stored in distinct partitions.
	records := []string{
		`{"_msg":"a","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"b","_time":"2025-01-01T02:00:00Z"}`,
		`{"_msg":"c","_time":"2025-01-01T03:00:00Z"}`,
		`{"_msg":"d","_time":"2025-01-02T01:00:00Z"}`,
		`{"_msg":"e","_time":"2025-01-02T02:00:00Z"}`,
		`{"_msg":"f","_time":"2025-01-02T03:00:00Z"}`,
	}

	// Every log is flushed separately, so it is stored in its own part.
	for _, record := range records {
		sut.JSONLineWrite(t, []string{record}, apptest.IngestOpts{})
		sut.ForceFlush(t)
	}

	checkQueryLimit(t, func(opts apptest.QueryOpts) *apptest.LogsQLQueryResponse {
		return sut.LogsQLQuery(t, "* | keep _msg, _time", opts)
	}, records)

	// The query doesn't return _time, so the limit query arg selects any logs, while sort_direction is ignored.
	got := sut.LogsQLQuery(t, "* | count() logs", apptest.QueryOpts{
		Limit:         "1",
		SortDirection: "asc",
	})
	assertLogsQLResponseEqual(t, got, &apptest.LogsQLQueryResponse{
		LogLines: []string{`{"logs":"6"}`},
	})
}

// TestVlsingleQueryLimit_IdenticalTimestamps verifies that /select/logsql/query returns exactly limit logs
// when the logs at the limit boundary share the same _time.
func TestVlsingleQueryLimit_IdenticalTimestamps(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()
	sut := tc.MustStartDefaultVlsingle()

	const (
		oldest = "2025-01-01T01:00:00Z"
		middle = "2025-01-01T02:00:00Z"
		newest = "2025-01-01T03:00:00Z"
	)
	ingestLogs := func(timestamps ...string) {
		t.Helper()

		var records []string
		for _, timestamp := range timestamps {
			records = append(records, fmt.Sprintf(`{"_msg":"foo","_time":%q}`, timestamp))
		}
		sut.JSONLineWrite(t, records, apptest.IngestOpts{})
		sut.ForceFlush(t)
	}

	// The logs with the middle _time are split between two parts, so the selected logs must be collected from both parts.
	ingestLogs(newest, middle, middle)
	ingestLogs(middle, middle, middle)
	ingestLogs(oldest)

	f := func(sortDirection string, wantTimestamps ...string) {
		t.Helper()

		var want []string
		for _, timestamp := range wantTimestamps {
			want = append(want, fmt.Sprintf(`{"_time":%q}`, timestamp))
		}
		got := sut.LogsQLQuery(t, "* | keep _time", apptest.QueryOpts{
			Limit:         "4",
			SortDirection: sortDirection,
		})
		assertLogsQLResponseOrdered(t, got, &apptest.LogsQLQueryResponse{LogLines: want})
	}

	f("", newest, middle, middle, middle)
	f("asc", oldest, middle, middle, middle)
}

// TestVlsingleQueryLimit_Failure verifies that /select/logsql/query rejects invalid limit, offset and sort_direction query args.
func TestVlsingleQueryLimit_Failure(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()
	sut := tc.MustStartDefaultVlsingle()

	f := func(opts apptest.QueryOpts) {
		t.Helper()

		response, statusCode := sut.LogsQLQueryRaw(t, "*", opts)
		if statusCode != http.StatusBadRequest {
			t.Fatalf("unexpected status code; got %d; want %d; response body\n%s", statusCode, http.StatusBadRequest, response)
		}
	}

	// negative limit
	f(apptest.QueryOpts{
		Limit: "-1",
	})

	// negative offset
	f(apptest.QueryOpts{
		Limit:  "1",
		Offset: "-1",
	})

	// invalid sort_direction
	f(apptest.QueryOpts{
		Limit:         "1",
		SortDirection: "bad",
	})

	// sort_direction without limit
	f(apptest.QueryOpts{
		SortDirection: "asc",
	})
}

// TestVlclusterQueryLimit_Success verifies that /select/logsql/query returns the logs selected by limit, offset and sort_direction query args
// when the logs are spread among storage nodes.
func TestVlclusterQueryLimit_Success(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()
	sut := tc.MustStartDefaultVlcluster()

	// The logs are sorted by _time in ascending order.
	records := []string{
		`{"_msg":"a","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"b","_time":"2025-01-01T02:00:00Z"}`,
		`{"_msg":"c","_time":"2025-01-01T03:00:00Z"}`,
		`{"_msg":"d","_time":"2025-01-02T01:00:00Z"}`,
		`{"_msg":"e","_time":"2025-01-02T02:00:00Z"}`,
		`{"_msg":"f","_time":"2025-01-02T03:00:00Z"}`,
	}

	// Adjacent logs are stored at distinct storage nodes, so the selected logs must be merged from both nodes.
	for i, record := range records {
		storage := sut.StorageNode(i % 2)
		storage.JSONLineWrite(t, []string{record}, apptest.IngestOpts{})
		storage.ForceFlush(t)
	}

	checkQueryLimit(t, func(opts apptest.QueryOpts) *apptest.LogsQLQueryResponse {
		return sut.LogsQLQuery(t, "* | keep _msg, _time", opts)
	}, records)
}

// checkQueryLimit verifies that query returns records selected by every combination of limit, offset and sort_direction query args.
//
// records must contain all the logs returned by query, sorted by _time in ascending order.
func checkQueryLimit(t *testing.T, query func(opts apptest.QueryOpts) *apptest.LogsQLQueryResponse, records []string) {
	t.Helper()

	recordsDesc := slices.Clone(records)
	slices.Reverse(recordsDesc)

	f := func(sortDirection string, offset, limit int, want []string) {
		t.Helper()

		got := query(apptest.QueryOpts{
			Limit:         fmt.Sprintf("%d", limit),
			Offset:        fmt.Sprintf("%d", offset),
			SortDirection: sortDirection,
		})
		assertLogsQLResponseOrdered(t, got, &apptest.LogsQLQueryResponse{LogLines: want})
	}

	for offset := range len(records) {
		for limit := 1; limit <= len(records); limit++ {
			end := min(offset+limit, len(records))
			f("", offset, limit, recordsDesc[offset:end])
			f("desc", offset, limit, recordsDesc[offset:end])
			f("asc", offset, limit, records[offset:end])
		}
	}
}
