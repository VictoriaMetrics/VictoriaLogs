package vlstorage

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

type expectedRow struct {
	timestamp int64
	stream    string
	msg       string
}

func addTestRows(t *testing.T, dayOffsets []int, batchesPerDay, rowsPerBatch int) map[expectedRow]int {
	t.Helper()

	st := &Storage{}
	now := time.Now().UTC().Truncate(time.Hour)
	want := make(map[expectedRow]int)

	for _, dayOffset := range dayOffsets {
		baseTS := now.Add(time.Duration(dayOffset) * 24 * time.Hour).UnixNano()
		for batch := range batchesPerDay {
			lr := logstorage.GetLogRows([]string{"stream"}, nil, nil, nil, "")
			for i := range rowsPerBatch {
				ts := baseTS + int64(batch*rowsPerBatch+i)
				stream := fmt.Sprintf("s%d", i%5)
				msg := fmt.Sprintf("day=%d batch=%d row=%d", dayOffset, batch, i)
				lr.MustAdd(logstorage.TenantID{}, ts, []logstorage.Field{
					{Name: "stream", Value: stream},
					{Name: "_msg", Value: msg},
				}, -1)
				want[expectedRow{timestamp: ts, stream: stream, msg: msg}]++
			}
			st.MustAddRows(lr)
			logstorage.PutLogRows(lr)
			if batch < batchesPerDay-1 {
				localStorage.DebugFlush()
			}
		}
	}

	return want
}

func verifyReopenedRows(t *testing.T, want map[expectedRow]int) {
	t.Helper()

	var ss logstorage.StorageStats
	localStorage.UpdateStats(&ss)
	if ss.PartitionsCount != 2 {
		t.Fatalf("unexpected partitions count after reopen: got %d; want 2", ss.PartitionsCount)
	}
	if got := ss.RowsCount(); got != uint64(len(want)) {
		t.Fatalf("unexpected rows count in stats after reopen: got %d; want %d", got, len(want))
	}

	q, err := logstorage.ParseQuery("* | fields _time, stream, _msg")
	if err != nil {
		t.Fatalf("cannot parse query: %s", err)
	}
	var qs logstorage.QueryStats
	qctx := logstorage.NewQueryContext(t.Context(), &qs, []logstorage.TenantID{{}}, q, false, nil)

	var mu sync.Mutex
	got := make(map[expectedRow]int, len(want))
	var callbackErr error
	err = localStorage.RunQuery(qctx, func(_ uint, db *logstorage.DataBlock) {
		timestamps, ok := db.GetTimestamps(nil)
		if !ok {
			mu.Lock()
			if callbackErr == nil {
				callbackErr = fmt.Errorf("missing or invalid _time column in result block")
			}
			mu.Unlock()
			return
		}
		streamCol := db.GetColumnByName("stream")
		msgCol := db.GetColumnByName("_msg")
		if streamCol == nil || msgCol == nil {
			mu.Lock()
			if callbackErr == nil {
				callbackErr = fmt.Errorf("missing stream or _msg column in result block")
			}
			mu.Unlock()
			return
		}

		mu.Lock()
		for i, ts := range timestamps {
			got[expectedRow{
				timestamp: ts,
				stream:    strings.Clone(streamCol.Values[i]),
				msg:       strings.Clone(msgCol.Values[i]),
			}]++
		}
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("RunQuery failed after reopen: %s", err)
	}
	if callbackErr != nil {
		t.Fatalf("RunQuery block check failed after reopen: %s", callbackErr)
	}
	if len(got) != len(want) {
		t.Fatalf("unexpected distinct rows count from RunQuery after reopen: got %d; want %d", len(got), len(want))
	}
	for row, wantCount := range want {
		if gotCount := got[row]; gotCount != wantCount {
			t.Fatalf("row mismatch after reopen for %+v: got count %d; want %d", row, gotCount, wantCount)
		}
	}
}

func TestForceMergeDuringStop(t *testing.T) {
	origPath := *storageDataPath
	t.Cleanup(func() {
		*storageDataPath = origPath
	})

	for iter := range 10 {
		*storageDataPath = t.TempDir()
		Init()

		wantRows := addTestRows(t, []int{-1, 0}, 4, 100)

		for range 4 {
			req := httptest.NewRequest(http.MethodPost, "/internal/force_merge", nil)
			w := httptest.NewRecorder()
			if !RequestHandler(w, req) {
				Stop()
				t.Fatalf("iter %d: RequestHandler returned false for /internal/force_merge", iter)
			}
			if w.Code != http.StatusOK {
				Stop()
				t.Fatalf("iter %d: unexpected status code: got %d; want %d", iter, w.Code, http.StatusOK)
			}
		}

		Stop()

		if n := activeForceMerges.Get(); n != 0 {
			t.Fatalf("iter %d: activeForceMerges must be 0 after Stop(); got %d", iter, n)
		}

		// Reopen and verify all partitions and ingested rows survived cleanly.
		func() {
			Init()
			defer Stop()
			verifyReopenedRows(t, wantRows)
		}()
	}

	// Verify that spawning background force-merge goroutines right before Stop()
	// on an empty storage waits for them to finish before closing localStorage.
	for iter := range 20 {
		*storageDataPath = t.TempDir()
		Init()

		for range 8 {
			req := httptest.NewRequest(http.MethodPost, "/internal/force_merge", nil)
			w := httptest.NewRecorder()
			if !RequestHandler(w, req) {
				Stop()
				t.Fatalf("empty iter %d: RequestHandler returned false for /internal/force_merge", iter)
			}
			if w.Code != http.StatusOK {
				Stop()
				t.Fatalf("empty iter %d: unexpected status code: got %d; want %d", iter, w.Code, http.StatusOK)
			}
		}

		Stop()

		if n := activeForceMerges.Get(); n != 0 {
			t.Fatalf("empty iter %d: activeForceMerges must be 0 after Stop(); got %d", iter, n)
		}
	}
}

func TestForceMergeNonLocalStorage(t *testing.T) {
	origAddrs := *storageNodeAddrs
	t.Cleanup(func() {
		*storageNodeAddrs = origAddrs
	})

	*storageNodeAddrs = []string{"127.0.0.1:1"}
	Init()
	defer Stop()

	req := httptest.NewRequest(http.MethodPost, "/internal/force_merge", nil)
	w := httptest.NewRecorder()
	if RequestHandler(w, req) {
		t.Fatalf("expected RequestHandler to return false for /internal/force_merge when using network storage")
	}
}
