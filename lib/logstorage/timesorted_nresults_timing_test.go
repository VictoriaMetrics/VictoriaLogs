package logstorage

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkStorageRunQuery_TimeSortedN(b *testing.B) {
	const days = 7

	s := MustOpenStorage(b.TempDir(), &StorageConfig{Retention: 2 * days * 24 * time.Hour})
	defer s.MustClose()

	tenantID := TenantID{AccountID: 1, ProjectID: 2}
	end := time.Now().Add(-time.Hour).Truncate(time.Hour).UnixNano()
	start := end - days*nsecsPerDay

	// The stream contains an info row per second, so it spans hundreds of blocks, and an error row per minute.
	// So the n-th newest error row is located at n/10080 of the time range from its end.
	lr := GetLogRows([]string{"app"}, nil, nil, nil, "")
	pad := strings.Repeat("x", 1000)
	var fields []Field
	addRow := func(level string, timestamp int64) {
		fields = append(fields[:0],
			Field{Name: "app", Value: "app-0"},
			Field{Name: "level", Value: level},
			Field{Name: "_msg", Value: pad},
		)
		lr.mustAdd(tenantID, timestamp, fields)
		if len(lr.timestamps) >= 10_000 {
			s.MustAddRows(lr)
			lr.ResetKeepSettings()
		}
	}
	for ts := start; ts < end; ts += nsecsPerSecond {
		level := "info"
		if (end-ts)%nsecsPerMinute == 0 {
			level = "error"
		}
		addRow(level, ts)
	}
	s.MustAddRows(lr)
	PutLogRows(lr)

	// Merge every partition into a single part, so the number of read blocks doesn't depend on background merges.
	s.DebugFlush()
	s.MustForceMerge("")

	f := func(name, query string, rowsExpected uint64) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()

			var blocks atomic.Uint64
			b.RunParallel(func(pb *testing.PB) {
				q, err := ParseQueryAtTimestamp(query, end)
				if err != nil {
					panic(fmt.Errorf("cannot parse [%s]: %w", query, err))
				}
				q.AddTimeFilter(start, end)

				for pb.Next() {
					var qs QueryStats
					var rows atomic.Uint64
					qctx := NewQueryContext(context.Background(), &qs, []TenantID{tenantID}, q, false, nil)
					err := s.RunQuery(qctx, func(_ uint, db *DataBlock) {
						rows.Add(uint64(db.RowsCount()))
					})
					if err != nil {
						panic(fmt.Errorf("unexpected error for [%s]: %w", query, err))
					}
					if got := rows.Load(); got != rowsExpected {
						panic(fmt.Errorf("unexpected number of rows for [%s]; got %d; want %d", query, got, rowsExpected))
					}
					blocks.Add(qs.BlocksProcessed)
				}
			})
			b.ReportMetric(float64(blocks.Load())/float64(b.N), "blocks/op")
		})
	}

	for _, limit := range []uint64{1, 1000, 5000, 9000} {
		f(fmt.Sprintf("error-limit-%d", limit), fmt.Sprintf(`level:error | sort by (_time desc) limit %d`, limit), limit)
	}
	f("all", `* | sort by (_time desc) limit 50`, 50)
	f("all-limit-10000", `* | sort by (_time desc) limit 10000`, 10000)
	f("nomatch", `nonexistentword | sort by (_time desc) limit 50`, 0)
}
