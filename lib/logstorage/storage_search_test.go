package logstorage

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/prefixfilter"
)

func TestStorageRunQuery(t *testing.T) {
	t.Parallel()

	const tenantsCount = 11
	const streamsPerTenant = 3
	const blocksPerStream = 5
	const rowsPerBlock = 7

	sc := &StorageConfig{
		Retention: 24 * time.Hour,
	}
	s := MustOpenStorage(t.TempDir(), sc)

	// fill the storage with data
	var allTenantIDs []TenantID
	baseTimestamp := time.Now().UnixNano() - 3600*1e9
	var fields []Field
	streamTags := []string{
		"job",
		"instance",
	}
	for i := range tenantsCount {
		tenantID := TenantID{
			AccountID: uint32(i),
			ProjectID: uint32(10*i + 1),
		}
		allTenantIDs = append(allTenantIDs, tenantID)
		for j := range streamsPerTenant {
			streamIDValue := fmt.Sprintf("stream_id=%d", j)
			for k := range blocksPerStream {
				lr := GetLogRows(streamTags, nil, nil, nil, "")
				for m := range rowsPerBlock {
					timestamp := baseTimestamp + int64(m)*1e9 + int64(k)
					// Append stream fields
					fields = append(fields[:0], Field{
						Name:  "job",
						Value: "foobar",
					}, Field{
						Name:  "instance",
						Value: fmt.Sprintf("host-%d:234", j),
					})
					// append the remaining fields
					fields = append(fields, Field{
						Name:  "_msg",
						Value: fmt.Sprintf("log message %d at block %d", m, k),
					})
					fields = append(fields, Field{
						Name:  "source-file",
						Value: "/foo/bar/baz",
					})
					fields = append(fields, Field{
						Name:  "tenant.id",
						Value: tenantID.String(),
					})
					fields = append(fields, Field{
						Name:  "stream-id",
						Value: streamIDValue,
					})
					lr.mustAdd(tenantID, timestamp, fields)
				}
				s.MustAddRows(lr)
				PutLogRows(lr)
			}
		}
	}
	sortTenantIDs(allTenantIDs)
	s.DebugFlush()

	mustRunQuery := func(t *testing.T, tenantIDs []TenantID, q *Query, writeBlock WriteDataBlockFunc) {
		t.Helper()
		qctx := newTestQueryContext(tenantIDs, q)
		err := s.RunQuery(qctx, writeBlock)
		if err != nil {
			t.Fatalf("unexpected error returned from the query [%s]: %s", q, err)
		}
	}

	// run tests on the storage data
	t.Run("missing-tenant", func(t *testing.T) {
		q := mustParseQuery(`"log message"`)
		tenantID := TenantID{
			AccountID: 0,
			ProjectID: 0,
		}
		writeBlock := func(_ uint, db *DataBlock) {
			panic(fmt.Errorf("unexpected match for %d rows", db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)
	})
	t.Run("missing-message-text", func(t *testing.T) {
		q := mustParseQuery(`foobar`)
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		writeBlock := func(_ uint, db *DataBlock) {
			panic(fmt.Errorf("unexpected match for %d rows", db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)
	})
	t.Run("matching-tenant-id", func(t *testing.T) {
		q := mustParseQuery(`tenant.id:*`)
		for i := range tenantsCount {
			tenantID := TenantID{
				AccountID: uint32(i),
				ProjectID: uint32(10*i + 1),
			}
			expectedTenantID := tenantID.String()
			var rowsCountTotal atomic.Uint32
			writeBlock := func(_ uint, db *DataBlock) {
				hasTenantIDColumn := false
				var columnNames []string
				columns := db.GetColumns(false)
				for _, c := range columns {
					if c.Name == "tenant.id" {
						hasTenantIDColumn = true
						if len(c.Values) != db.RowsCount() {
							panic(fmt.Errorf("unexpected number of rows in column %q; got %d; want %d", c.Name, len(c.Values), db.RowsCount()))
						}
						for _, v := range c.Values {
							if v != expectedTenantID {
								panic(fmt.Errorf("unexpected tenant.id; got %s; want %s", v, expectedTenantID))
							}
						}
					}
					columnNames = append(columnNames, c.Name)
				}
				if !hasTenantIDColumn {
					panic(fmt.Errorf("missing tenant.id column among columns: %q", columnNames))
				}
				rowsCountTotal.Add(uint32(db.RowsCount()))
			}
			tenantIDs := []TenantID{tenantID}
			mustRunQuery(t, tenantIDs, q, writeBlock)

			expectedRowsCount := streamsPerTenant * blocksPerStream * rowsPerBlock
			if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
				t.Fatalf("unexpected number of matching rows; got %d; want %d", n, expectedRowsCount)
			}
		}
	})
	t.Run("matching-multiple-tenant-ids", func(t *testing.T) {
		q := mustParseQuery(`"log message"`)
		var rowsCountTotal atomic.Uint32
		writeBlock := func(_ uint, db *DataBlock) {
			rowsCountTotal.Add(uint32(db.RowsCount()))
		}
		mustRunQuery(t, allTenantIDs, q, writeBlock)

		expectedRowsCount := tenantsCount * streamsPerTenant * blocksPerStream * rowsPerBlock
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of matching rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-multitenant-query-tenant-filter", func(t *testing.T) {
		f := func(t *testing.T, query string, rowsExpected int) {
			t.Helper()

			q := mustParseQuery(query)
			qs := &QueryStats{}
			qctx := NewQueryContext(context.Background(), qs, nil, true, q, false, nil)

			var rowsCountTotal atomic.Uint32
			writeBlock := func(_ uint, db *DataBlock) {
				rowsCountTotal.Add(uint32(db.RowsCount()))

				// Verify that vl_account_id and vl_project_id columns contain the tenant of every row.
				accountIDs := db.GetColumnByName("vl_account_id")
				projectIDs := db.GetColumnByName("vl_project_id")
				tenantIDs := db.GetColumnByName("tenant.id")
				if accountIDs == nil || projectIDs == nil || tenantIDs == nil {
					panic(fmt.Errorf("missing vl_account_id, vl_project_id or tenant.id column for the query [%s]", q))
				}
				for i, tenantIDExpected := range tenantIDs.Values {
					tenantID := fmt.Sprintf("{accountID=%s,projectID=%s}", accountIDs.Values[i], projectIDs.Values[i])
					if tenantID != tenantIDExpected {
						panic(fmt.Errorf("unexpected tenant for the query [%s]; got %s; want %s", q, tenantID, tenantIDExpected))
					}
				}

				// Verify that _stream contains the tenant of every row.
				streams := db.GetColumnByName("_stream")
				if streams == nil {
					panic(fmt.Errorf("missing _stream column for the query [%s]", q))
				}
				for i, stream := range streams.Values {
					suffix := fmt.Sprintf(`,job="foobar",vl_account_id="%s",vl_project_id="%s"}`, accountIDs.Values[i], projectIDs.Values[i])
					if !strings.HasSuffix(stream, suffix) {
						panic(fmt.Errorf("unexpected _stream for the query [%s]; got %s; want it to end with %s", q, stream, suffix))
					}
				}
			}
			if err := s.RunQuery(qctx, writeBlock); err != nil {
				t.Fatalf("unexpected error returned from the query [%s]: %s", q, err)
			}

			if n := rowsCountTotal.Load(); n != uint32(rowsExpected) {
				t.Fatalf("unexpected number of matching rows for query %q; got %d; want %d", query, n, rowsExpected)
			}
		}

		rowsPerTenant := streamsPerTenant * blocksPerStream * rowsPerBlock
		rowsPerTenantStream := blocksPerStream * rowsPerBlock
		rowsTotal := tenantsCount * rowsPerTenant
		f(t, `vl_account_id:2`, rowsPerTenant)
		f(t, `vl_account_id:2 AND _stream:{job="foobar",instance="host-1:234"}`, rowsPerTenantStream)
		f(t, `vl_account_id:2 OR vl_project_id:31`, 2*rowsPerTenant)
		f(t, `!vl_account_id:2`, rowsTotal-rowsPerTenant)

		// vl_account_id and vl_project_id in stream filters
		f(t, `{vl_account_id="2",instance="host-1:234"}`, rowsPerTenantStream)
		f(t, `{vl_account_id=~"1"}`, rowsPerTenant)
		f(t, `{vl_account_id="2" or vl_project_id="31"}`, 2*rowsPerTenant)
		f(t, `{vl_account_id!="2"}`, rowsTotal-rowsPerTenant)
		f(t, `!{vl_account_id="2"}`, rowsTotal-rowsPerTenant)

		// vl_account_id and vl_project_id in both stream filters and field filters
		f(t, `{vl_account_id="2"} vl_project_id:=21`, rowsPerTenant)
		f(t, `{vl_account_id="2"} vl_project_id:=31`, 0)
		f(t, `{vl_account_id=~"1|2"} vl_project_id:=11`, rowsPerTenant)
		f(t, `{vl_account_id="2"} or vl_project_id:=31`, 2*rowsPerTenant)
		f(t, `{instance="host-1:234"} vl_account_id:in(1,2)`, 2*rowsPerTenantStream)
		f(t, `{vl_account_id="2"} stream-id:="stream_id=1"`, rowsPerTenantStream)
		f(t, `{vl_account_id="2"} !{instance="host-1:234"}`, rowsPerTenant-rowsPerTenantStream)

		// regexp, in and not_in in stream filters must match the whole tenant value.
		// The stored tenants have vl_account_id from 0 to 10 and vl_project_id=10*vl_account_id+1.
		f(t, `{vl_account_id=~"0"}`, rowsPerTenant)
		f(t, `{vl_account_id=~"1.*"}`, 2*rowsPerTenant)
		f(t, `{vl_account_id!~"1|2"}`, rowsTotal-2*rowsPerTenant)
		f(t, `{vl_account_id!~"1.*"}`, rowsTotal-2*rowsPerTenant)
		f(t, `{vl_project_id=~"[12]1"}`, 2*rowsPerTenant)
		f(t, `{vl_account_id in (1,2)}`, 2*rowsPerTenant)
		f(t, `{vl_account_id not_in (1,2)}`, rowsTotal-2*rowsPerTenant)
		f(t, `{vl_account_id in (*)}`, rowsTotal)
		f(t, `{vl_account_id not_in (*)}`, 0)
		f(t, `{vl_account_id=~"1|2",instance=~"host-[01]:234"}`, 4*rowsPerTenantStream)

		// stream filters with multiple OR branches
		f(t, `{vl_account_id="1",instance="host-0:234" or vl_account_id="2",instance="host-1:234"}`, 2*rowsPerTenantStream)
		f(t, `{vl_account_id="1" or vl_account_id="2",instance="host-1:234"}`, rowsPerTenant+rowsPerTenantStream)
		f(t, `{vl_account_id=~"1|2",instance=~"host-[01]:234" or vl_project_id="31"}`, 4*rowsPerTenantStream+rowsPerTenant)
		f(t, `{vl_account_id="1",instance="host-0:234" or vl_account_id="1",instance="host-1:234"} error`, 0)
		f(t, `{vl_account_id="1",instance="host-0:234" or vl_account_id="1",instance="host-1:234"} "log message"`, 2*rowsPerTenantStream)

		// vl_account_id in stream filters inside subqueries
		f(t, `{vl_account_id="2"} _msg:in({vl_account_id="3"} | fields _msg)`, rowsPerTenant)
		f(t, `{vl_account_id="2"} _msg:in({vl_account_id="12345"} | fields _msg)`, 0)
	})
	t.Run("matching-in-filter", func(t *testing.T) {
		q := mustParseQuery(`source-file:in(foobar,/foo/bar/baz)`)
		var rowsCountTotal atomic.Uint32
		writeBlock := func(_ uint, db *DataBlock) {
			rowsCountTotal.Add(uint32(db.RowsCount()))
		}
		mustRunQuery(t, allTenantIDs, q, writeBlock)

		expectedRowsCount := tenantsCount * streamsPerTenant * blocksPerStream * rowsPerBlock
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of matching rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("stream-filter-mismatch", func(t *testing.T) {
		q := mustParseQuery(`_stream:{job="foobar",instance=~"host-.+:2345"} log`)
		writeBlock := func(_ uint, db *DataBlock) {
			panic(fmt.Errorf("unexpected match for %d rows", db.RowsCount()))
		}
		mustRunQuery(t, allTenantIDs, q, writeBlock)
	})
	t.Run("matching-stream-id", func(t *testing.T) {
		for i := range streamsPerTenant {
			q := mustParseQuery(fmt.Sprintf(`log _stream:{job="foobar",instance="host-%d:234"} AND stream-id:*`, i))
			tenantID := TenantID{
				AccountID: 1,
				ProjectID: 11,
			}
			expectedStreamID := fmt.Sprintf("stream_id=%d", i)
			var rowsCountTotal atomic.Uint32
			writeBlock := func(_ uint, db *DataBlock) {
				hasStreamIDColumn := false
				var columnNames []string
				columns := db.GetColumns(false)
				for _, c := range columns {
					if c.Name == "stream-id" {
						hasStreamIDColumn = true
						if len(c.Values) != db.RowsCount() {
							panic(fmt.Errorf("unexpected number of rows for column %q; got %d; want %d", c.Name, len(c.Values), db.RowsCount()))
						}
						for _, v := range c.Values {
							if v != expectedStreamID {
								panic(fmt.Errorf("unexpected stream-id; got %s; want %s", v, expectedStreamID))
							}
						}
					}
					columnNames = append(columnNames, c.Name)
				}
				if !hasStreamIDColumn {
					panic(fmt.Errorf("missing stream-id column among columns: %q", columnNames))
				}
				rowsCountTotal.Add(uint32(db.RowsCount()))
			}
			tenantIDs := []TenantID{tenantID}
			mustRunQuery(t, tenantIDs, q, writeBlock)

			expectedRowsCount := blocksPerStream * rowsPerBlock
			if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
				t.Fatalf("unexpected number of rows for stream %d; got %d; want %d", i, n, expectedRowsCount)
			}
		}
	})
	t.Run("matching-multiple-stream-ids-with-re-filter", func(t *testing.T) {
		q := mustParseQuery(`_msg:log _stream:{job="foobar",instance=~"host-[^:]+:234"} and re("message [02] at")`)
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		var rowsCountTotal atomic.Uint32
		writeBlock := func(_ uint, db *DataBlock) {
			rowsCountTotal.Add(uint32(db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)

		expectedRowsCount := streamsPerTenant * blocksPerStream * 2
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-time-range-exact", func(t *testing.T) {
		minTimestamp := baseTimestamp + (rowsPerBlock-2)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock-1)*1e9 - 1
		q := mustParseQuery(fmt.Sprintf(`_time:[%d,%d]`, minTimestamp, maxTimestamp))
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		var rowsCountTotal atomic.Uint32
		writeBlock := func(_ uint, db *DataBlock) {
			// Verify that the returned timestamps are in the given time range.
			timestamps, ok := db.GetTimestamps(nil)
			if !ok {
				panic(fmt.Errorf("cannot obtain timestamps from the returned logs"))
			}
			for _, ts := range timestamps {
				if ts < minTimestamp || ts > maxTimestamp {
					panic(fmt.Errorf("timestamp=%d is outside the selected time range [%d; %d]", ts, minTimestamp, maxTimestamp))
				}
			}

			rowsCountTotal.Add(uint32(db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)

		expectedRowsCount := streamsPerTenant * blocksPerStream
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-time-range-with-options-time-offset", func(t *testing.T) {
		minTimestamp := baseTimestamp + (rowsPerBlock-2)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock-1)*1e9 - 1
		q := mustParseQuery(fmt.Sprintf(`options(time_offset=1s) _time:[%d,%d]`, minTimestamp, maxTimestamp))
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		var rowsCountTotal atomic.Uint32
		writeBlock := func(_ uint, db *DataBlock) {
			// Verify that the returned timestamps are in the given time range.
			timestamps, ok := db.GetTimestamps(nil)
			if !ok {
				panic(fmt.Errorf("cannot obtain timestamps from the returned logs"))
			}
			for _, ts := range timestamps {
				if ts < minTimestamp || ts > maxTimestamp {
					panic(fmt.Errorf("timestamp=%d is outside the selected time range [%d; %d]", ts, minTimestamp, maxTimestamp))
				}
			}

			rowsCountTotal.Add(uint32(db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)

		expectedRowsCount := streamsPerTenant * blocksPerStream
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-time-range-with-options-time-offset-stats-by-time", func(t *testing.T) {
		minTimestamp := baseTimestamp + (rowsPerBlock-3)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock-1)*1e9 - 1
		q := mustParseQuery(fmt.Sprintf(`
			options(time_offset=1s) _time:[%d,%d]
			    | stats by (_time:1s)
			        count() hits
			`, minTimestamp, maxTimestamp))
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}

		var mLock sync.Mutex
		m := make(map[int64]string)
		writeBlock := func(_ uint, db *DataBlock) {
			rowsCount := db.RowsCount()
			columns := db.GetColumns(false)
			if len(columns) != 2 {
				panic(fmt.Errorf("unexpected number of columns; got %d; want 2", len(columns)))
			}

			for i := range rowsCount {
				timestamp := int64(0)
				hits := ""
				for _, c := range columns {
					v := c.Values[i]
					switch c.Name {
					case "_time":
						ts, ok := TryParseTimestampRFC3339Nano(v)
						if !ok {
							panic(fmt.Errorf("cannot parse timestamp %q", v))
						}
						timestamp = ts
					case "hits":
						hits = v
					}
				}

				mLock.Lock()
				m[timestamp] = hits
				mLock.Unlock()
			}
		}

		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)

		tBase := minTimestamp - minTimestamp%nsecsPerSecond

		mExpected := map[int64]string{
			tBase:                  "15",
			tBase + nsecsPerSecond: "15",
		}
		if !reflect.DeepEqual(m, mExpected) {
			t.Fatalf("unexpected results; got\n%v\nwant\n%v", m, mExpected)
		}
	})
	t.Run("matching-stream-id-with-time-range", func(t *testing.T) {
		minTimestamp := baseTimestamp + (rowsPerBlock-2)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock-1)*1e9 - 1
		q := mustParseQuery(fmt.Sprintf(`_time:[%d,%d] _stream:{job="foobar",instance="host-1:234"}`, minTimestamp, maxTimestamp))
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		var rowsCountTotal atomic.Uint32
		writeBlock := func(_ uint, db *DataBlock) {
			rowsCountTotal.Add(uint32(db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)

		expectedRowsCount := blocksPerStream
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-stream-id-missing-time-range", func(t *testing.T) {
		minTimestamp := baseTimestamp + (rowsPerBlock+1)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock+2)*1e9
		q := mustParseQuery(fmt.Sprintf(`_stream:{job="foobar",instance="host-1:234"} _time:[%d, %d)`, minTimestamp, maxTimestamp))
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		writeBlock := func(_ uint, db *DataBlock) {
			panic(fmt.Errorf("unexpected match for %d rows", db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)
	})
	t.Run("missing-time-range", func(t *testing.T) {
		minTimestamp := baseTimestamp + (rowsPerBlock+1)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock+2)*1e9
		q := mustParseQuery(fmt.Sprintf(`_time:[%d, %d)`, minTimestamp, maxTimestamp))
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		writeBlock := func(_ uint, db *DataBlock) {
			panic(fmt.Errorf("unexpected match for %d rows", db.RowsCount()))
		}
		tenantIDs := []TenantID{tenantID}
		mustRunQuery(t, tenantIDs, q, writeBlock)
	})
	t.Run("field_names-all", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldNames(qctx, "")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{"_msg", 1155},
			{"_stream", 1155},
			{"_stream_id", 1155},
			{"_time", 1155},
			{"instance", 1155},
			{"job", 1155},
			{"source-file", 1155},
			{"stream-id", 1155},
			{"tenant.id", 1155},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("field_names-with-filter", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldNames(qctx, "o")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{"job", 1155},
			{"source-file", 1155},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("field_names-some", func(t *testing.T) {
		q := mustParseQuery(`_stream:{instance=~"host-1:.+"}`)
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldNames(qctx, "")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{"_msg", 385},
			{"_stream", 385},
			{"_stream_id", 385},
			{"_time", 385},
			{"instance", 385},
			{"job", 385},
			{"source-file", 385},
			{"stream-id", 385},
			{"tenant.id", 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("field_values-nolimit", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldValues(qctx, "_stream", "", 0)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`{instance="host-0:234",job="foobar"}`, 385},
			{`{instance="host-1:234",job="foobar"}`, 385},
			{`{instance="host-2:234",job="foobar"}`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("field_values-with-filter", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldValues(qctx, "_stream", "1:23", 0)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`{instance="host-1:234",job="foobar"}`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("field_values-limit-reached", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldValues(qctx, "_stream", "", 3)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`{instance="host-0:234",job="foobar"}`, 385},
			{`{instance="host-1:234",job="foobar"}`, 385},
			{`{instance="host-2:234",job="foobar"}`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("field_values-limit-not-reached", func(t *testing.T) {
		q := mustParseQuery("instance:='host-1:234'")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetFieldValues(qctx, "_stream", "", 4)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`{instance="host-1:234",job="foobar"}`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("stream_field_names", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetStreamFieldNames(qctx, "")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{"instance", 1155},
			{"job", 1155},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("stream_field_names-with-filter", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetStreamFieldNames(qctx, "ob")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{"job", 1155},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("stream_field_values-nolimit", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetStreamFieldValues(qctx, "instance", "", 0)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`host-0:234`, 385},
			{`host-1:234`, 385},
			{`host-2:234`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("stream_field_values-with-filter", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetStreamFieldValues(qctx, "instance", "t-2", 0)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`host-2:234`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("stream_field_values-limit", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		values, err := s.GetStreamFieldValues(qctx, "instance", "", 3)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`host-0:234`, 385},
			{`host-1:234`, 385},
			{`host-2:234`, 385},
		}
		if !reflect.DeepEqual(values, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", values, resultsExpected)
		}
	})
	t.Run("streams", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetStreams(qctx, 0)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		resultsExpected := []ValueWithHits{
			{`{instance="host-0:234",job="foobar"}`, 385},
			{`{instance="host-1:234",job="foobar"}`, 385},
			{`{instance="host-2:234",job="foobar"}`, 385},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})
	t.Run("stream_ids", func(t *testing.T) {
		q := mustParseQuery("*")
		qctx := newTestQueryContext(allTenantIDs, q)
		results, err := s.GetStreamIDs(qctx, 0)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		// Verify the first 5 results with the smallest _stream_id value.
		sort.Slice(results, func(i, j int) bool {
			return results[i].Value < results[j].Value
		})
		results = results[:5]

		resultsExpected := []ValueWithHits{
			{"000000000000000140c1914be0226f8185f5b00551fb3b2d", 35},
			{"000000000000000177edafcd46385c778b57476eb5b92233", 35},
			{"0000000000000001f5b4cae620b5e85d6ef5f2107fe00274", 35},
			{"000000010000000b40c1914be0226f8185f5b00551fb3b2d", 35},
			{"000000010000000b77edafcd46385c778b57476eb5b92233", 35},
		}
		if !reflect.DeepEqual(results, resultsExpected) {
			t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
		}
	})

	t.Run("tenant_ids", func(t *testing.T) {
		tenantIDs, err := s.GetTenantIDs(context.TODO(), 0, time.Now().UnixNano())
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(tenantIDs, allTenantIDs) {
			t.Fatalf("unexpected GetTenantIDs result; got: %v, want: %v", tenantIDs, allTenantIDs)
		}
	})

	// Run more complex tests
	f := func(t *testing.T, query string, rowsExpected [][]Field) {
		t.Helper()

		q := mustParseQuery(query)
		var resultRowsLock sync.Mutex
		var resultRows [][]Field
		writeBlock := func(_ uint, db *DataBlock) {
			columns := db.GetColumns(false)
			if len(columns) == 0 {
				return
			}

			for i := range len(columns[0].Values) {
				row := make([]Field, len(columns))
				for j, bc := range columns {
					row[j] = Field{
						Name:  strings.Clone(bc.Name),
						Value: strings.Clone(bc.Values[i]),
					}
				}
				resultRowsLock.Lock()
				resultRows = append(resultRows, row)
				resultRowsLock.Unlock()
			}
		}
		mustRunQuery(t, allTenantIDs, q, writeBlock)

		assertRowsEqual(t, resultRows, rowsExpected)
	}

	t.Run("stats-count-total", func(t *testing.T) {
		f(t, `* | stats count() rows`, [][]Field{
			{
				{"rows", "1155"},
			},
		})
	})
	t.Run("stats-switch", func(t *testing.T) {
		f(t, `* | stats count() as rows, count() switch(default as other, case({instance="host-1:234"}) host1, if({instance="host-2:234"}) host2)`, [][]Field{
			{
				{"rows", "1155"},
				{"other", "385"},
				{"host1", "385"},
				{"host2", "385"},
			},
		})
	})
	t.Run("query_stats-sum_len", func(t *testing.T) {
		f(t, `* | sum_len(*) | query_stats | keep TimestampsRead, ValuesRead, RowsFound`, [][]Field{
			{
				{"TimestampsRead", "0"},
				{"ValuesRead", "1155"},
				{"RowsFound", "1155"},
			},
		})
	})
	t.Run("query_stats-subquery", func(t *testing.T) {
		f(t, `non-existing-field:in("message" | uniq tenant.id) | query_stats | keep TimestampsRead, ValuesRead, RowsFound`, [][]Field{
			{
				{"TimestampsRead", "0"},
				{"ValuesRead", "1155"},
				{"RowsFound", "1155"},
			},
		})
	})
	t.Run("query_stats-timestamp-math", func(t *testing.T) {
		f(t, `* | math _time + 123 as _time | keep _time | query_stats | keep TimestampsRead, ValuesRead, RowsFound`, [][]Field{
			{
				{"TimestampsRead", "1155"},
				{"ValuesRead", "0"},
				{"RowsFound", "1155"},
			},
		})
	})
	t.Run("_stream_id-filter", func(t *testing.T) {
		f(t, `_stream_id:in(tenant.id:2 | fields _stream_id) | stats count() rows`, [][]Field{
			{
				{"rows", "105"},
			},
		})
	})
	t.Run("field-prefix-filter-match", func(t *testing.T) {
		f(t, `s*:foo | stats count() rows`, [][]Field{
			{
				{"rows", "1155"},
			},
		})
	})
	t.Run("field-prefix-filter-match-in-filter-pipe", func(t *testing.T) {
		f(t, `* | format "foo" as bar | filter s*:foo | stats count() rows`, [][]Field{
			{
				{"rows", "1155"},
			},
		})
	})
	t.Run("field-prefix-filter-non-existing-prefix", func(t *testing.T) {
		f(t, `f*:foo | stats count() rows`, [][]Field{
			{
				{"rows", "0"},
			},
		})
	})
	t.Run("field-prefix-filter-all-fields-match", func(t *testing.T) {
		f(t, `*:0 | stats count() rows`, [][]Field{
			{
				{"rows", "675"},
			},
		})
	})
	t.Run("field-prefix-filter-all-fields-mismatch", func(t *testing.T) {
		f(t, `*:123343 | stats count() rows`, [][]Field{
			{
				{"rows", "0"},
			},
		})
	})
	t.Run("in-filter-with-subquery-match", func(t *testing.T) {
		f(t, `tenant.id:in(tenant.id:2 | fields tenant.id) | stats count() rows`, [][]Field{
			{
				{"rows", "105"},
			},
		})
	})
	t.Run("in-filter-with-subquery-mismatch", func(t *testing.T) {
		f(t, `tenant.id:in(tenant.id:23243 | fields tenant.id) | stats count() rows`, [][]Field{
			{
				{"rows", "0"},
			},
		})
	})
	t.Run("conditional-stats", func(t *testing.T) {
		f(t, `* | stats
			count() rows_total,
			count() if (stream-id:0) stream_0_rows,
			count() if (stream-id:1123) stream_x_rows
		`, [][]Field{
			{
				{"rows_total", "1155"},
				{"stream_0_rows", "385"},
				{"stream_x_rows", "0"},
			},
		})
	})
	t.Run("in-filter-with-subquery-in-conditional-stats-mismatch", func(t *testing.T) {
		f(t, `* | stats
			count() rows_total,
			count() if (tenant.id:in(tenant.id:3 | fields tenant.id)) rows_nonzero,
			count() if (tenant.id:in(tenant.id:23243 | fields tenant.id)) rows_zero
		`, [][]Field{
			{
				{"rows_total", "1155"},
				{"rows_nonzero", "105"},
				{"rows_zero", "0"},
			},
		})
	})
	t.Run("union-pipe", func(t *testing.T) {
		f(t, `{instance=~"host-1.+"} | union ({instance=~"host-2.+"}) | count() hits`, [][]Field{
			{
				{"hits", "770"},
			},
		})
	})
	t.Run("stream-filter-single", func(t *testing.T) {
		f(t, `{job="foobar",instance=~"host-1.+"} | count() hits`, [][]Field{
			{
				{"hits", "385"},
			},
		})
		f(t, `{instance=~"host-1.+" or instance=~"host-2.+"} | count() hits`, [][]Field{
			{
				{"hits", "770"},
			},
		})
	})
	t.Run("stream-filter-multi", func(t *testing.T) {
		f(t, `{job="foobar"} {instance=~"host-1.+"} | count() hits`, [][]Field{
			{
				{"hits", "385"},
			},
		})
		f(t, `{instance=~"host-1.+"} {job="foobar"} | count() hits`, [][]Field{
			{
				{"hits", "385"},
			},
		})
		f(t, `{job="foobar"} ({instance=~"host-1.+"} or {instance=~"host-2.+"}) | count() hits`, [][]Field{
			{
				{"hits", "770"},
			},
		})
	})
	t.Run("pipe-extract", func(t *testing.T) {
		f(t, `* | extract "host-<host>:" from instance | uniq (host) with hits | sort by (host)`, [][]Field{
			{
				{"host", "0"},
				{"hits", "385"},
			},
			{
				{"host", "1"},
				{"hits", "385"},
			},
			{
				{"host", "2"},
				{"hits", "385"},
			},
		})
	})
	t.Run("pipe-extract-if-filter-with-subquery", func(t *testing.T) {
		f(t, `* | extract
				if (tenant.id:in(tenant.id:(3 or 4) | fields tenant.id))
				"host-<host>:" from instance
			| filter host:~"1|2"
			| uniq (tenant.id, host) with hits
			| sort by (tenant.id, host)`, [][]Field{
			{
				{"tenant.id", "{accountID=3,projectID=31}"},
				{"host", "1"},
				{"hits", "35"},
			},
			{
				{"tenant.id", "{accountID=3,projectID=31}"},
				{"host", "2"},
				{"hits", "35"},
			},
			{
				{"tenant.id", "{accountID=4,projectID=41}"},
				{"host", "1"},
				{"hits", "35"},
			},
			{
				{"tenant.id", "{accountID=4,projectID=41}"},
				{"host", "2"},
				{"hits", "35"},
			},
		})
	})
	t.Run("pipe-extract-if-filter-with-subquery-non-empty-host", func(t *testing.T) {
		f(t, `* | extract
				if (tenant.id:in(tenant.id:3 | fields tenant.id))
				"host-<host>:" from instance
			| filter host:*
			| uniq (host) with hits
			| sort by (host)`, [][]Field{
			{
				{"host", "0"},
				{"hits", "35"},
			},
			{
				{"host", "1"},
				{"hits", "35"},
			},
			{
				{"host", "2"},
				{"hits", "35"},
			},
		})
	})
	t.Run("pipe-extract-if-filter-with-subquery-empty-host", func(t *testing.T) {
		f(t, `* | extract
				if (tenant.id:in(tenant.id:3 | fields tenant.id))
				"host-<host>:" from instance
			| filter host:""
			| uniq (host) with hits
			| sort by (host)`, [][]Field{
			{
				{"host", ""},
				{"hits", "1050"},
			},
		})
	})
	t.Run("stream_context-noop-1", func(t *testing.T) {
		f(t, `"message 3 at block 1"
			| stream_context before 0
			| stats count() rows`, [][]Field{
			{
				{"rows", "66"},
			},
		})
	})
	t.Run("stream_context-noop-2", func(t *testing.T) {
		f(t, `"message 3 at block 1"
			| stream_context before 0 after 0
			| stats count() rows`, [][]Field{
			{
				{"rows", "66"},
			},
		})
	})
	t.Run("stream_context-before-1", func(t *testing.T) {
		f(t, `"message 3 at block 1"
			| stream_context before 1
			| stats count() rows`, [][]Field{
			{
				{"rows", "99"},
			},
		})
	})
	t.Run("stream_context-after-1", func(t *testing.T) {
		f(t, `"message 3 at block 1"
			| stream_context after 1
			| stats count() rows`, [][]Field{
			{
				{"rows", "99"},
			},
		})
	})
	t.Run("stream_context-before-after-1", func(t *testing.T) {
		f(t, `"message 3 at block 1"
			| stream_context before 1 after 1
			| stats count() rows`, [][]Field{
			{
				{"rows", "132"},
			},
		})
	})
	t.Run("stream_context-before-1000", func(t *testing.T) {
		f(t, `"message 4"
			| stream_context before 1000
			| stats count() rows`, [][]Field{
			{
				{"rows", "990"},
			},
		})
	})
	t.Run("stream_context-after-1000", func(t *testing.T) {
		f(t, `"message 4"
			| stream_context after 1000
			| stats count() rows`, [][]Field{
			{
				{"rows", "660"},
			},
		})
	})
	t.Run("stream_context-before-after-1000", func(t *testing.T) {
		f(t, `"message 4"
			| stream_context before 1000 after 1000
			| stats count() rows`, [][]Field{
			{
				{"rows", "1320"},
			},
		})
	})
	t.Run("pipe-join", func(t *testing.T) {
		// left join
		f(t, `'message 5' | stats by (instance) count() x
			| join on (instance) (
				'block 0' instance:host-1 | stats by (instance)
					count() total,
					count_uniq(stream-id) streams,
					count_uniq(stream-id) x
			)`, [][]Field{
			{
				{"instance", "host-0:234"},
				{"x", "55"},
			},
			{
				{"instance", "host-2:234"},
				{"x", "55"},
			},
			{
				{"instance", "host-1:234"},
				{"x", "55"},
				{"total", "77"},
				{"streams", "1"},
			},
		})

		// inner join
		f(t, `'message 5' | stats by (instance) count() x
			| join on (instance) (
				'block 0' instance:host-1 | stats by (instance)
					count() total,
					count_uniq(stream-id) streams,
					count_uniq(stream-id) x
			) inner`, [][]Field{
			{
				{"instance", "host-1:234"},
				{"x", "55"},
				{"total", "77"},
				{"streams", "1"},
			},
		})
	})
	t.Run("pipe-join-prefix", func(t *testing.T) {
		f(t, `'message 5' | stats by (instance) count() x
			| join on (instance) (
				'block 0' instance:host-1 | stats by (instance)
					count() total,
					count_uniq(stream-id) streams,
					count_uniq(stream-id) x
			) prefix "abc."`, [][]Field{
			{
				{"instance", "host-0:234"},
				{"x", "55"},
			},
			{
				{"instance", "host-2:234"},
				{"x", "55"},
			},
			{
				{"instance", "host-1:234"},
				{"x", "55"},
				{"abc.total", "77"},
				{"abc.streams", "1"},
				{"abc.x", "1"},
			},
		})
	})
	t.Run("pipe-join-inline-rows", func(t *testing.T) {
		f(t, `'message 5' | stats by (instance) count() x
			| join on (instance) rows(
				{"instance":"host-0:234","foo":"bar"}
				{"instance":"host-2:234","abc":"def","x":"y","z":"qwe"}
			)`, [][]Field{
			{
				{"instance", "host-0:234"},
				{"x", "55"},
				{"foo", "bar"},
			},
			{
				{"instance", "host-2:234"},
				{"x", "55"},
				{"abc", "def"},
				{"z", "qwe"},
			},
			{
				{"instance", "host-1:234"},
				{"x", "55"},
			},
		})
	})
	t.Run("pipe-join-inline-rows-prefix", func(t *testing.T) {
		f(t, `'message 5' | stats by (instance) count() x
			| join on (instance) rows(
				{"instance":"host-0:234","foo":"bar"}
				{"instance":"host-2:234","abc":"def","x":"y","z":"qwe"}
			) prefix "abc."`, [][]Field{
			{
				{"instance", "host-0:234"},
				{"x", "55"},
				{"abc.foo", "bar"},
			},
			{
				{"instance", "host-2:234"},
				{"x", "55"},
				{"abc.abc", "def"},
				{"abc.x", "y"},
				{"abc.z", "qwe"},
			},
			{
				{"instance", "host-1:234"},
				{"x", "55"},
			},
		})
	})

	// Close the storage
	s.MustClose()
}

func mustParseQuery(query string) *Query {
	q, err := ParseQuery(query)
	if err != nil {
		panic(fmt.Errorf("BUG: cannot parse [%s]: %w", query, err))
	}
	return q
}

func TestStorageSearch(t *testing.T) {
	t.Parallel()

	const tenantsCount = 11
	const streamsPerTenant = 3
	const blocksPerStream = 5
	const rowsPerBlock = 7

	sc := &StorageConfig{
		Retention: 24 * time.Hour,
	}
	s := MustOpenStorage(t.TempDir(), sc)

	// fill the storage with data.
	var allTenantIDs []TenantID
	baseTimestamp := time.Now().UnixNano() - 3600*1e9
	var fields []Field
	streamTags := []string{
		"job",
		"instance",
	}
	for i := range tenantsCount {
		tenantID := TenantID{
			AccountID: uint32(i),
			ProjectID: uint32(10*i + 1),
		}
		allTenantIDs = append(allTenantIDs, tenantID)
		for j := range streamsPerTenant {
			for k := range blocksPerStream {
				lr := GetLogRows(streamTags, nil, nil, nil, "")
				for m := range rowsPerBlock {
					timestamp := baseTimestamp + int64(m)*1e9 + int64(k)
					// Append stream fields
					fields = append(fields[:0], Field{
						Name:  "job",
						Value: "foobar",
					}, Field{
						Name:  "instance",
						Value: fmt.Sprintf("host-%d:234", j),
					})
					// append the remaining fields
					fields = append(fields, Field{
						Name:  "_msg",
						Value: fmt.Sprintf("log message %d at block %d", m, k),
					})
					fields = append(fields, Field{
						Name:  "source-file",
						Value: "/foo/bar/baz",
					})
					lr.mustAdd(tenantID, timestamp, fields)
				}
				s.MustAddRows(lr)
				PutLogRows(lr)
			}
		}
	}
	s.DebugFlush()

	// run tests on the filled storage
	const workersCount = 3

	getBaseFilter := func(minTimestamp, maxTimestamp int64, sf *StreamFilter) filter {
		var filters []filter
		filters = append(filters, &filterTime{
			minTimestamp: minTimestamp,
			maxTimestamp: maxTimestamp,
		})
		if sf != nil {
			filters = append(filters, newFilterStream(sf))
		}
		return newFilterAnd(filters)
	}

	t.Run("missing-tenant-smaller-than-existing", func(_ *testing.T) {
		tenantID := TenantID{
			AccountID: 0,
			ProjectID: 0,
		}
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, nil)
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		processBlock := func(_ uint, _ *blockResult) {
			panic(fmt.Errorf("unexpected match"))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)
	})
	t.Run("missing-tenant-bigger-than-existing", func(_ *testing.T) {
		tenantID := TenantID{
			AccountID: tenantsCount + 1,
			ProjectID: 0,
		}
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, nil)
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		processBlock := func(_ uint, _ *blockResult) {
			panic(fmt.Errorf("unexpected match"))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)
	})
	t.Run("missing-tenant-middle", func(_ *testing.T) {
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 0,
		}
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, nil)
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		processBlock := func(_ uint, _ *blockResult) {
			panic(fmt.Errorf("unexpected match"))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)
	})
	t.Run("matching-tenant-id", func(t *testing.T) {
		for i := range tenantsCount {
			tenantID := TenantID{
				AccountID: uint32(i),
				ProjectID: uint32(10*i + 1),
			}
			minTimestamp := baseTimestamp
			maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
			f := getBaseFilter(minTimestamp, maxTimestamp, nil)
			sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
			qs := &QueryStats{}
			var rowsCountTotal atomic.Uint32
			processBlock := func(_ uint, br *blockResult) {
				rowsCountTotal.Add(uint32(br.rowsLen))
			}
			s.searchParallel(workersCount, sso, qs, nil, processBlock)

			expectedRowsCount := streamsPerTenant * blocksPerStream * rowsPerBlock
			if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
				t.Fatalf("unexpected number of matching rows; got %d; want %d", n, expectedRowsCount)
			}
		}
	})
	t.Run("matching-multiple-tenant-ids", func(t *testing.T) {
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, nil)
		sso := newTestStorageSearchOptions(allTenantIDs, f, []string{"_msg"})
		qs := &QueryStats{}
		var rowsCountTotal atomic.Uint32
		processBlock := func(_ uint, br *blockResult) {
			rowsCountTotal.Add(uint32(br.rowsLen))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)

		expectedRowsCount := tenantsCount * streamsPerTenant * blocksPerStream * rowsPerBlock
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of matching rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("stream-filter-mismatch", func(_ *testing.T) {
		sf := mustNewTestStreamFilter(`{job="foobar",instance=~"host-.+:2345"}`)
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, sf)
		sso := newTestStorageSearchOptions(allTenantIDs, f, []string{"_msg"})
		qs := &QueryStats{}
		processBlock := func(_ uint, _ *blockResult) {
			panic(fmt.Errorf("unexpected match"))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)
	})
	t.Run("matching-stream-id", func(t *testing.T) {
		for i := range streamsPerTenant {
			sf := mustNewTestStreamFilter(fmt.Sprintf(`{job="foobar",instance="host-%d:234"}`, i))
			tenantID := TenantID{
				AccountID: 1,
				ProjectID: 11,
			}
			minTimestamp := baseTimestamp
			maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
			f := getBaseFilter(minTimestamp, maxTimestamp, sf)
			sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
			qs := &QueryStats{}
			var rowsCountTotal atomic.Uint32
			processBlock := func(_ uint, br *blockResult) {
				rowsCountTotal.Add(uint32(br.rowsLen))
			}
			s.searchParallel(workersCount, sso, qs, nil, processBlock)

			expectedRowsCount := blocksPerStream * rowsPerBlock
			if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
				t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
			}
		}
	})
	t.Run("matching-multiple-stream-ids", func(t *testing.T) {
		sf := mustNewTestStreamFilter(`{job="foobar",instance=~"host-[^:]+:234"}`)
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, sf)
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		var rowsCountTotal atomic.Uint32
		processBlock := func(_ uint, br *blockResult) {
			rowsCountTotal.Add(uint32(br.rowsLen))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)

		expectedRowsCount := streamsPerTenant * blocksPerStream * rowsPerBlock
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-multiple-stream-ids-with-re-filter", func(t *testing.T) {
		sf := mustNewTestStreamFilter(`{job="foobar",instance=~"host-[^:]+:234"}`)
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		minTimestamp := baseTimestamp
		maxTimestamp := baseTimestamp + rowsPerBlock*1e9 + blocksPerStream
		f := getBaseFilter(minTimestamp, maxTimestamp, sf)
		f = newFilterAnd([]filter{
			f,
			newFilterRegexp("_msg", mustCompileRegex("message [02] at ")),
		})
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		var rowsCountTotal atomic.Uint32
		processBlock := func(_ uint, br *blockResult) {
			rowsCountTotal.Add(uint32(br.rowsLen))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)

		expectedRowsCount := streamsPerTenant * blocksPerStream * 2
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-stream-id-smaller-time-range", func(t *testing.T) {
		sf := mustNewTestStreamFilter(`{job="foobar",instance="host-1:234"}`)
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		minTimestamp := baseTimestamp + (rowsPerBlock-2)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock-1)*1e9 - 1
		f := getBaseFilter(minTimestamp, maxTimestamp, sf)
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		var rowsCountTotal atomic.Uint32
		processBlock := func(_ uint, br *blockResult) {
			rowsCountTotal.Add(uint32(br.rowsLen))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)

		expectedRowsCount := blocksPerStream
		if n := rowsCountTotal.Load(); n != uint32(expectedRowsCount) {
			t.Fatalf("unexpected number of rows; got %d; want %d", n, expectedRowsCount)
		}
	})
	t.Run("matching-stream-id-missing-time-range", func(_ *testing.T) {
		sf := mustNewTestStreamFilter(`{job="foobar",instance="host-1:234"}`)
		tenantID := TenantID{
			AccountID: 1,
			ProjectID: 11,
		}
		minTimestamp := baseTimestamp + (rowsPerBlock+1)*1e9
		maxTimestamp := baseTimestamp + (rowsPerBlock+2)*1e9
		f := getBaseFilter(minTimestamp, maxTimestamp, sf)
		sso := newTestStorageSearchOptions([]TenantID{tenantID}, f, []string{"_msg"})
		qs := &QueryStats{}
		processBlock := func(_ uint, _ *blockResult) {
			panic(fmt.Errorf("unexpected match"))
		}
		s.searchParallel(workersCount, sso, qs, nil, processBlock)
	})

	s.MustClose()
}

func TestParseStreamFieldsSuccess(t *testing.T) {
	t.Parallel()

	f := func(s, resultExpected string) {
		t.Helper()

		labels, err := parseStreamFields(nil, s)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		result := MarshalFieldsToJSON(nil, labels)
		if string(result) != resultExpected {
			t.Fatalf("unexpected result\ngot\n%s\nwant\n%s", result, resultExpected)
		}
	}

	f(`{}`, `{}`)
	f(`{foo="bar"}`, `{"foo":"bar"}`)
	f(`{a="b",c="d"}`, `{"a":"b","c":"d"}`)
	f(`{a="a=,b\"c}",b="d"}`, `{"a":"a=,b\"c}","b":"d"}`)
}

func newTestStorageSearchOptions(tenantIDs []TenantID, f filter, neededColumns []string) *storageSearchOptions {
	var pf prefixfilter.Filter
	pf.AddAllowFilters(neededColumns)

	return &storageSearchOptions{
		tenantIDs:    tenantIDs,
		minTimestamp: math.MinInt64,
		maxTimestamp: math.MaxInt64,
		filter:       f,
		fieldsFilter: &pf,
	}
}

func TestValueWithHitsMarshalUnmarshal(t *testing.T) {
	vh := &ValueWithHits{
		Value: "foo",
		Hits:  1234,
	}

	data := vh.Marshal(nil)

	vh2 := &ValueWithHits{}
	tail, err := vh2.UnmarshalInplace(data)
	if err != nil {
		t.Fatalf("cannot unmarshal ValueWithHits: %s", err)
	}
	if len(tail) > 0 {
		t.Fatalf("unexpected non-empty tail left; len(tail)=%d", len(tail))
	}

	if !reflect.DeepEqual(vh, vh2) {
		t.Fatalf("unexpected unmarshaled ValueWithHits; got %#v; want %#v", vh, vh2)
	}
}

func TestDataBlock_MarshalUnmarshal(t *testing.T) {
	f := func(db *DataBlock) {
		t.Helper()

		data := db.Marshal(nil)

		db2 := &DataBlock{}

		tail, _, err := db2.UnmarshalInplace(data, nil)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if len(tail) > 0 {
			t.Fatalf("unexpected non-empty tail returned; len(tail)=%d", len(tail))
		}

		if len(db2.columns) == 0 {
			db2.columns = nil
		}
		if !reflect.DeepEqual(db, db2) {
			t.Fatalf("unexpected DataBlock after unmarshaling\ngot\n%#v\nwant\n%#v", db2, db)
		}
	}

	var db *DataBlock

	// empty DataBlock
	db = &DataBlock{}
	f(db)

	// Zero rows, non-zero columns
	db = &DataBlock{
		columns: []BlockColumn{
			{
				Name: "foo",
			},
			{
				Name: "bar",
			},
		},
	}
	f(db)

	// Non-zero rows, non-zero columns
	db = &DataBlock{
		columns: []BlockColumn{
			{
				Name:   "foo",
				Values: []string{"a", "b", "c"},
			},
			{
				Name:   "bar",
				Values: []string{"", "sfdsffs", ""},
			},
		},
	}
	f(db)

	// Const columns
	db = &DataBlock{
		columns: []BlockColumn{
			{
				Name:   "foo",
				Values: []string{"a", "a", "a"},
			},
			{
				Name:   "bar",
				Values: []string{"x", "y", "z"},
			},
		},
	}
	f(db)

	// Timestamp column
	db = &DataBlock{
		columns: []BlockColumn{
			{
				Name:   "_time",
				Values: []string{"2025-01-20T10:20:30Z", "2025-01-20T10:20:30.124Z", "2025-01-20T10:20:30.123456789Z"},
			},
		},
	}
	f(db)

	// Non-zero columns, plus timestamps column
	db = &DataBlock{
		columns: []BlockColumn{
			{
				Name:   "foo",
				Values: []string{"a", "a", "a"},
			},
			{
				Name:   "_time",
				Values: []string{"2025-01-20T10:20:30Z", "2025-01-20T10:20:30.124Z", "2025-01-20T10:20:30.123456789Z"},
			},
		},
	}
	f(db)
}

func TestStorageSearchHiddenFieldsFilters(t *testing.T) {
	t.Parallel()

	tenantIDs := []TenantID{
		{
			AccountID: 123,
			ProjectID: 456,
		},
	}

	cfg := &StorageConfig{
		Retention: 30 * 24 * time.Hour,
	}
	s := MustOpenStorage(t.TempDir(), cfg)

	now := time.Now().UnixNano()

	check := func(qStr string, hiddenFieldsFilters, rowsExpected []string) {
		t.Helper()
		checkQueryResults(t, s, now, tenantIDs, qStr, hiddenFieldsFilters, rowsExpected)
	}

	storeRowsForSearchHiddenFieldsFilters(s, tenantIDs, now)

	// Verify that all the rows are successfully written
	q := `*`
	hiddenFieldsFilters := []string{}
	check(q+" | count() rows", hiddenFieldsFilters, []string{`{"rows":"3500"}`})

	// Select the specific log
	q = `"value #12" "day 2" "streamID=3" | limit 1 | keep row_id, tenant_id, app, host`
	hiddenFieldsFilters = []string{}
	check(q, hiddenFieldsFilters, []string{`{"row_id":"12","tenant_id":"{accountID=123,projectID=456}","app":"app-203","host":"host-3"}`})

	// Hide tenant_id and host fields
	q = `"value #12" "day 2" "streamID=3" | limit 1 | keep row_id, tenant_id, app, host`
	hiddenFieldsFilters = []string{"tenant_id", "ho*"}
	check(q, hiddenFieldsFilters, []string{`{"row_id":"12","app":"app-203"}`})

	// Search for the visible field
	q = `host:="host-3"`
	hiddenFieldsFilters = []string{"tenant_id"}
	check(q+" | count() rows", hiddenFieldsFilters, []string{`{"rows":"700"}`})

	// Search for the hidden field
	q = `host:="host-3"`
	hiddenFieldsFilters = []string{"tenant_id", "ho*"}
	check(q+" | count() rows", hiddenFieldsFilters, []string{`{"rows":"0"}`})

	// Search the _msg field, which is stored with an empty column name.
	q = `_msg:"value"`
	hiddenFieldsFilters = []string{}
	check(q+" | count() rows", hiddenFieldsFilters, []string{`{"rows":"3500"}`})

	// Search the hidden _msg field
	q = `_msg:"value"`
	hiddenFieldsFilters = []string{"_msg"}
	check(q+" | count() rows", hiddenFieldsFilters, []string{`{"rows":"0"}`})

	s.MustClose()
}

func storeRowsForSearchHiddenFieldsFilters(s *Storage, tenantIDs []TenantID, now int64) {
	// Generate rows and put them in the storage

	streamTags := []string{
		"host",
		"app",
	}

	lr := GetLogRows(streamTags, nil, nil, nil, "")
	var fields []Field

	const days = 7
	const streamsPerTenant = 5
	const rowsPerDayPerStream = 100

	for rowID := range rowsPerDayPerStream {
		for streamID := range streamsPerTenant {
			fields = append(fields[:0], Field{
				Name:  "host",
				Value: fmt.Sprintf("host-%d", streamID),
			}, Field{
				Name:  "app",
				Value: fmt.Sprintf("app-%d", 200+streamID),
			})
			for _, tenantID := range tenantIDs {
				for dayID := range int64(days) {
					fields = append(fields, Field{
						Name:  "_msg",
						Value: fmt.Sprintf("value #%d at the day %d for the tenantID=%s and streamID=%d", rowID, dayID, tenantID, streamID),
					}, Field{
						Name:  "row_id",
						Value: fmt.Sprintf("%d", rowID),
					}, Field{
						Name:  "tenant_id",
						Value: tenantID.String(),
					})
					timestamp := now - dayID*nsecsPerDay
					lr.mustAdd(tenantID, timestamp, fields)
					if lr.NeedFlush() {
						s.MustAddRows(lr)
						lr.ResetKeepSettings()
					}
				}
			}
		}
	}
	s.MustAddRows(lr)
	PutLogRows(lr)

	s.DebugFlush()
}

func newTestQueryContext(tenantIDs []TenantID, q *Query) *QueryContext {
	qs := &QueryStats{}
	return NewQueryContext(context.Background(), qs, tenantIDs, false, q, false, nil)
}

func TestStorageGetFieldNamesMultitenant(t *testing.T) {
	t.Parallel()

	path := t.TempDir()
	s := MustOpenStorage(path, &StorageConfig{
		Retention: 24 * time.Hour,
	})
	defer s.MustClose()

	now := time.Now().UnixNano()
	lr := GetLogRows(nil, nil, nil, nil, "")
	for i := range 3 {
		tenantID := TenantID{
			AccountID: uint32(i + 1),
			ProjectID: uint32(i + 11),
		}
		fields := []Field{
			{Name: "_msg", Value: fmt.Sprintf("message-%d", i)},
		}
		if i < 2 {
			fields = append(fields,
				Field{Name: "vl_account_id", Value: "stored-account-id"},
				Field{Name: "vl_project_id", Value: "stored-project-id"},
			)
		}
		lr.mustAdd(tenantID, now+int64(i), fields)
	}
	s.MustAddRows(lr)
	PutLogRows(lr)
	s.DebugFlush()

	q := mustParseQuery("vl_account_id:*")
	qs := &QueryStats{}
	qctx := NewQueryContext(context.Background(), qs, nil, true, q, false, nil)
	results, err := s.GetFieldNames(qctx, "vl_")
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	resultsExpected := []ValueWithHits{
		{"vl_account_id", 3},
		{"vl_project_id", 3},
	}
	if !reflect.DeepEqual(results, resultsExpected) {
		t.Fatalf("unexpected result; got\n%v\nwant\n%v", results, resultsExpected)
	}
}

func TestInitTenantStreamFilters(t *testing.T) {
	t.Parallel()

	f := func(query, resultExpected string) {
		t.Helper()

		q := mustParseQuery(query)
		qStr := q.String()
		if result := initTenantStreamFilters(q).String(); result != resultExpected {
			t.Fatalf("unexpected result for query [%s]\ngot\n%s\nwant\n%s", query, result, resultExpected)
		}
		if s := q.String(); s != qStr {
			t.Fatalf("the original query must not be modified\ngot\n%s\nwant\n%s", s, qStr)
		}
	}

	f(`{app="nginx"} error`, `{app="nginx"} error`)
	f(`{vl_account_id="12",app="nginx"} error`, `{app="nginx"} vl_account_id:=12 error`)
	f(`{vl_account_id!="12"}`, `!vl_account_id:=12`)
	f(`!{vl_account_id="12"}`, `!(vl_account_id:=12)`)
	f(`{vl_account_id in ("12","13")}`, `vl_account_id:~"^(?:12|13)$"`)
	f(`{vl_account_id="12" or app="nginx"}`, `vl_account_id:=12 or {app="nginx"}`)
	f(`{vl_account_id="12"} x:in({vl_account_id="13"} | fields x)`, `vl_account_id:=12 x:in({vl_account_id="13"} | fields x)`)
	f(`options(global_filter=({vl_account_id="12"})) error`, `options(global_filter=(vl_account_id:=12)) error`)

	// vl_account_id and vl_project_id in both stream filters and field filters
	f(`{vl_account_id="12",app="nginx"} vl_project_id:=34`, `{app="nginx"} vl_account_id:=12 vl_project_id:=34`)
	f(`{vl_account_id="12"} or vl_project_id:=34`, `vl_account_id:=12 or vl_project_id:=34`)
	f(`vl_account_id:=12 {vl_project_id="34"} error`, `vl_project_id:=34 vl_account_id:=12 error`)

	// regexp, in and not_in in stream filters
	f(`{vl_account_id=~"1.*"}`, `vl_account_id:~"^(?:1.*)$"`)
	f(`{vl_account_id!~"1|2"}`, `!vl_account_id:~"^(?:1|2)$"`)
	f(`{vl_account_id not_in ("12","13")}`, `!vl_account_id:~"^(?:12|13)$"`)
	f(`{vl_account_id in (*)}`, `vl_account_id:~"^(?:.*)$"`)
	f(`{vl_account_id=~"1",app=~"ng.*"}`, `{app=~"ng.*"} vl_account_id:~"^(?:1)$"`)

	// stream filters with multiple OR branches
	f(`{vl_account_id="12",app="nginx" or vl_account_id="13",app="apache"} error`, `(vl_account_id:=12 {app="nginx"} or vl_account_id:=13 {app="apache"}) error`)
	f(`{vl_account_id="12" or vl_account_id="13",app="nginx" or job="x"}`, `vl_account_id:=12 or vl_account_id:=13 {app="nginx"} or {job="x"}`)
	f(`{vl_account_id="12",vl_project_id="34",app="nginx" or vl_project_id!="35"} error`, `(vl_account_id:=12 vl_project_id:=34 {app="nginx"} or !vl_project_id:=35) error`)
	f(`!{vl_account_id="12",app="nginx" or vl_account_id="13"}`, `!(vl_account_id:=12 {app="nginx"} or vl_account_id:=13)`)
}

func TestGetTenantFilter(t *testing.T) {
	t.Parallel()

	tenantRows := [][]Field{
		{
			{Name: "vl_account_id", Value: "1"},
			{Name: "vl_project_id", Value: "11"},
		},
		{
			{Name: "vl_account_id", Value: "2"},
			{Name: "vl_project_id", Value: "21"},
		},
		{
			{Name: "vl_account_id", Value: "1"},
			{Name: "vl_project_id", Value: "21"},
		},
	}

	f := func(query string, matchingTenantIndexesExpected []int) {
		t.Helper()

		q := mustParseQuery(query)
		tf := getTenantFilter(q.getFinalFilter())

		var matchingTenantIndexes []int
		for i, rows := range tenantRows {
			if tf.matchRow(rows) {
				matchingTenantIndexes = append(matchingTenantIndexes, i)
			}
		}
		if !reflect.DeepEqual(matchingTenantIndexes, matchingTenantIndexesExpected) {
			t.Fatalf("unexpected tenant filter matches for query %q; got %v; want %v", query, matchingTenantIndexes, matchingTenantIndexesExpected)
		}
	}

	f(`vl_account_id:1`, []int{0, 2})
	f(`vl_account_id:=1`, []int{0, 2})
	f(`vl_account_id:~"1|2"`, []int{0, 1, 2})
	f(`vl_account_id:in(1,2)`, []int{0, 1, 2})
	f(`vl_project_id:21`, []int{1, 2})
	f(`vl_account_id:1 AND vl_project_id:21`, []int{2})
	f(`vl_account_id:1 AND foo:bar`, []int{0, 2})
	f(`vl_account_id:2 OR vl_project_id:11`, []int{0, 1})
	f(`vl_account_id:2 OR foo:bar`, []int{0, 1, 2})
	f(`foo:bar`, []int{0, 1, 2})
	f(`!vl_account_id:1`, []int{1})
	f(`vl_account_id:!~"1"`, []int{1})
	f(`!foo:bar`, []int{0, 1, 2})
	f(`!(vl_account_id:1 OR vl_project_id:21)`, nil)
	f(`!(vl_account_id:1 vl_project_id:21)`, []int{0, 1})
	f(`!(vl_account_id:1 foo:bar)`, []int{0, 1, 2})
	f(`!{vl_account_id="1"}`, []int{1})
	f(`!{vl_account_id="1",vl_project_id="21"}`, []int{0, 1})
	f(`!{vl_account_id="1",app="nginx"}`, []int{0, 1, 2})
}

func TestStorageRunQueryMemoryLimiter(t *testing.T) {
	// This test reads and mutates the process-global query memory limiter, so it cannot run in parallel.

	s := MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 24 * time.Hour})
	defer s.MustClose()

	const streamsCount = 10
	const blocksPerStream = 4
	const rowsPerBlock = 10

	tenantID := TenantID{AccountID: 0, ProjectID: 1}
	streamTags := []string{"instance"}
	baseTimestamp := time.Now().UnixNano() - 3600*1e9

	var fields []Field
	for j := range streamsCount {
		for k := range blocksPerStream {
			lr := GetLogRows(streamTags, nil, nil, nil, "")
			for m := range rowsPerBlock {
				timestamp := baseTimestamp + int64(m)*1e9 + int64(k)
				fields = append(fields[:0], Field{
					Name:  "instance",
					Value: fmt.Sprintf("host-%d", j),
				}, Field{
					Name:  "_msg",
					Value: fmt.Sprintf("log message %d at block %d", m, k),
				})
				lr.mustAdd(tenantID, timestamp, fields)
			}
			s.MustAddRows(lr)
			PutLogRows(lr)
		}
	}
	s.DebugFlush()

	runQuery := func(query string) error {
		q := mustParseQuery(query)
		qctx := newTestQueryContext([]TenantID{tenantID}, q)
		return s.RunQuery(qctx, func(_ uint, _ *DataBlock) {})
	}

	t.Run("released", func(t *testing.T) {
		queries := []string{
			`* | stats by (instance) count() x | join on (instance) (*)`,
			`{instance="host-1"} | union ({instance="host-2"}) | count() hits`,
			`'log message' | stream_context before 2`,
		}
		for _, query := range queries {
			if err := runQuery(query); err != nil {
				t.Fatalf("unexpected error for query [%s]: %s", query, err)
			}
			if n := getQueryMemoryLimiter().getUsage(); n != 0 {
				t.Fatalf("unexpected query memory usage after query [%s]; got %d bytes; want 0", query, n)
			}
		}
	})

	t.Run("limit-exceeded", func(t *testing.T) {
		// Shrink the limiter to zero, so every attempt to reserve memory fails.
		ml := getQueryMemoryLimiter()
		origMaxSize := ml.MaxSize
		ml.MaxSize = 0
		defer func() {
			ml.MaxSize = origMaxSize
		}()

		queries := []string{
			`* | sort by (_msg)`,
			`* | stats by (instance) count() x | join on (instance) (*)`,
			`'log message' | stream_context before 2`,
		}
		for _, query := range queries {
			err := runQuery(query)
			if err == nil {
				t.Fatalf("expecting non-nil error for query [%s]", query)
			}
			if !strings.Contains(err.Error(), "not enough memory:") {
				t.Fatalf("unexpected error for query [%s]: %s", query, err)
			}
		}

		if n := getQueryMemoryLimiter().getUsage(); n != 0 {
			t.Fatalf("unexpected query memory usage after the queries; got %d bytes; want 0", n)
		}
	})
}

func TestGetRowsMemoryLimitExceeded(t *testing.T) {
	// This test mutates the process-global query memory limiter, so it cannot run in parallel.
	ml := getQueryMemoryLimiter()
	origMaxSize := ml.MaxSize
	ml.MaxSize = 0
	defer func() {
		ml.MaxSize = origMaxSize
	}()

	var br blockResult
	br.mustInitFromRows([][]Field{{{Name: "foo", Value: "bar"}}})

	const blocksCount = 100
	blocksWritten := 0
	runQuery := func(qctx *QueryContext, writeBlock writeBlockResultFunc) error {
		for range blocksCount {
			if err := qctx.Context.Err(); err != nil {
				return err
			}
			writeBlock(0, &br)
			blocksWritten++
		}
		return nil
	}

	qctx := newTestQueryContext(nil, mustParseQuery("*"))
	var mem queryMemoryReservation
	_, err := getRows(qctx, runQuery, &mem)
	if err == nil {
		t.Fatalf("expecting non-nil error")
	}
	if !strings.Contains(err.Error(), "not enough memory:") {
		t.Fatalf("unexpected error: %s", err)
	}
	if blocksWritten == blocksCount {
		t.Fatalf("the query must be canceled after the denied reservation; got all the %d blocks written", blocksCount)
	}
}
