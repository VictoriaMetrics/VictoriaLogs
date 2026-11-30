package logstorage

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestInitTimeSortedNThreshold_Success(t *testing.T) {
	f := func(qStr string, idxExpected int, nExpected int, isDescExpected bool, timeOffsetExpected int64) {
		t.Helper()

		q, err := ParseQuery(qStr)
		if err != nil {
			t.Fatalf("cannot parse [%s]: %s", qStr, err)
		}
		pipes, th := initTimeSortedNThreshold(q.pipes, -q.opts.timeOffset)
		if th == nil {
			t.Fatalf("expecting a threshold for [%s]", qStr)
		}
		if th.n != nExpected {
			t.Fatalf("unexpected n; got %d; want %d", th.n, nExpected)
		}
		if th.isDesc != isDescExpected {
			t.Fatalf("unexpected isDesc; got %v; want %v", th.isDesc, isDescExpected)
		}
		if th.timeOffset != timeOffsetExpected {
			t.Fatalf("unexpected timeOffset for [%s]; got %d; want %d", qStr, th.timeOffset, timeOffsetExpected)
		}

		// Only the pipe at idxExpected must be replaced with the copy, which has the threshold.
		if len(pipes) != len(q.pipes) {
			t.Fatalf("unexpected number of pipes; got %d; want %d", len(pipes), len(q.pipes))
		}
		for i := range pipes {
			if i != idxExpected {
				if pipes[i] != q.pipes[i] {
					t.Fatalf("unexpected pipe #%d change for [%s]", i, qStr)
				}
				continue
			}
			ps := getTimeSortedNTestPipeSort(pipes[i])
			if ps.timeSortedNThreshold != th {
				t.Fatalf("missing threshold at pipe #%d for [%s]", i, qStr)
			}
			if getTimeSortedNTestPipeSort(q.pipes[i]).timeSortedNThreshold != nil {
				t.Fatalf("unexpected threshold at the original pipe #%d for [%s]", i, qStr)
			}
		}
	}

	// desc direction
	f("* | sort (_time) desc limit 10", 0, 10, true, 0)
	f("* | sort by (_time desc) limit 20", 0, 20, true, 0)
	f(`* | first 10 (_time desc)`, 0, 10, true, 0)
	f(`* | last 10 (_time)`, 0, 10, true, 0)

	// asc direction
	f("* | sort (_time) limit 10", 0, 10, false, 0)
	f("* | sort (_time desc) desc limit 10", 0, 10, false, 0)

	// offset
	f("* | sort (_time) desc offset 5 limit 10", 0, 15, true, 0)

	// rank
	f("* | sort (_time desc) limit 5 rank as position", 0, 5, true, 0)

	// pipes in front of the sort pipe, which keep _time values
	f("* | fields _time, x | delete x | sort (_time desc) limit 5", 2, 5, true, 0)
	f("* | time_add 1h at x | sort (_time desc) limit 5", 1, 5, true, 0)

	// time offset of the query and time_add on _time shift _time values
	f("options(time_offset=1h) * | sort (_time desc) limit 5", 0, 5, true, -nsecsPerHour)
	f("* | time_add 1h | sort (_time desc) limit 5", 1, 5, true, -nsecsPerHour)
	f("options(time_offset=1h) * | time_add -2h | sort (_time desc) limit 5", 1, 5, true, nsecsPerHour)
	f("* | time_add 1h | time_add 2h | sort (_time desc) limit 5", 2, 5, true, -3*nsecsPerHour)

	// arbitrary pipes after the sort pipe
	f("* | sort (_time desc) limit 5 | keep x", 0, 5, true, 0)
	f("* | sort (_time desc) limit 5 | sort (_time) limit 3", 0, 5, true, 0)
}

func TestInitTimeSortedNThreshold_Failure(t *testing.T) {
	f := func(qStr string) {
		t.Helper()

		q, err := ParseQuery(qStr)
		if err != nil {
			t.Fatalf("cannot parse [%s]: %s", qStr, err)
		}
		pipes, th := initTimeSortedNThreshold(q.pipes, 0)
		if th != nil {
			t.Fatalf("unexpected threshold for [%s]", qStr)
		}
		if len(pipes) != len(q.pipes) || (len(pipes) > 0 && &pipes[0] != &q.pipes[0]) {
			t.Fatalf("unexpected pipes change for [%s]", qStr)
		}
	}

	// missing sort pipe
	f("*")
	f("foo | count()")

	// sort by non-_time field
	f("* | sort by (x desc) limit 5")

	// sort by multiple fields
	f("* | sort (_time desc, x) limit 5")

	// missing limit
	f("* | sort (_time desc)")

	// partition by
	f("* | sort (_time desc) limit 5 partition by (x)")

	// pipes in front of the sort pipe, which depend on other rows
	f("* | limit 100 | sort (_time desc) limit 5")

	// the first sort pipe isn't eligible
	f("* | sort (x) limit 10 | sort (_time desc) limit 5")
}

func TestTimeSortedNThreshold(t *testing.T) {
	f := func(isDesc bool, n int) {
		t.Helper()

		th := newTimeSortedNThreshold(uint64(n), isDesc, 0)

		rnd := rand.New(rand.NewSource(int64(n)))
		var seen []int64
		for range 30 {
			timestamps := make([]int64, rnd.Intn(10))
			for i := range timestamps {
				// Small values lead to identical timestamps.
				timestamps[i] = rnd.Int63n(100)
			}
			th.update(timestamps)
			seen = append(seen, timestamps...)

			if len(seen) < n {
				if th.canSkipTimeRange(math.MinInt64, math.MinInt64) || th.canSkipTimeRange(math.MaxInt64, math.MaxInt64) {
					t.Fatalf("unexpected skip after seeing %d rows out of %d", len(seen), n)
				}
				continue
			}

			// The threshold must be equal to the n-th best value seen so far.
			sorted := slices.Clone(seen)
			slices.Sort(sorted)
			if isDesc {
				slices.Reverse(sorted)
			}
			want := sorted[n-1]
			if got := th.load(); got != want {
				t.Fatalf("unexpected threshold; got %d; want %d; seen: %v", got, want, sorted)
			}

			// Time ranges with the threshold cannot be skipped, while time ranges with only worse values can be skipped.
			better, worse := want+1, want-1
			if !isDesc {
				better, worse = want-1, want+1
			}
			if th.canSkipTimeRange(want, want) || th.canSkipTimeRange(min(want, better), max(want, better)) {
				t.Fatalf("unexpected skip of the time range with the threshold %d", want)
			}
			if !th.canSkipTimeRange(worse, worse) {
				t.Fatalf("expecting skip of the time range %d, which is worse than the threshold %d", worse, want)
			}
		}
	}

	for _, n := range []int{1, 2, 7, 50} {
		f(true, n)
		f(false, n)
	}
}

func TestTimeSortedNThreshold_TimeOffset(t *testing.T) {
	// The _time values read from the storage are decreased by the timeOffset before they are passed to pipes.
	th := newTimeSortedNThreshold(1, true, 100)
	th.update([]int64{1000})

	if th.canSkipTimeRange(0, 1100) {
		t.Fatalf("unexpected skip of the time range, which contains the threshold after applying the time offset")
	}
	if !th.canSkipTimeRange(0, 1099) {
		t.Fatalf("expecting skip of the time range, which is worse than the threshold after applying the time offset")
	}
}

func TestStorageRunQuery_TimeSortedN(t *testing.T) {
	const days = 3
	const slicesCount = 48
	const rowsPerSlice = 250

	s := MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 7 * 24 * time.Hour})
	defer s.MustClose()

	tenantID := TenantID{AccountID: 1, ProjectID: 2}
	otherTenantID := TenantID{AccountID: 3, ProjectID: 4}

	end := time.Now().Add(-time.Hour).Truncate(time.Hour).UnixNano()
	start := end - days*nsecsPerDay
	sliceWidth := (end - start) / slicesCount

	// Ingest time slices in random order and flush every slice into a separate part,
	// so the data is spread among partitions, parts and blocks, and the newest data isn't ingested last.
	rnd := rand.New(rand.NewSource(1))
	pad := strings.Repeat("x", 4000)
	var fields []Field
	for _, sliceIdx := range rnd.Perm(slicesCount) {
		lr := GetLogRows([]string{"app"}, nil, nil, nil, "")
		sliceStart := start + int64(sliceIdx)*sliceWidth
		for i := range rowsPerSlice {
			ts := sliceStart + rnd.Int63n(sliceWidth)
			if i%50 == 0 {
				// Identical timestamps across streams and slices.
				ts = sliceStart
			}
			level := "info"
			if rnd.Intn(40) == 0 {
				level = "error"
			}
			fields = append(fields[:0],
				Field{Name: "app", Value: fmt.Sprintf("app-%d", i%3)},
				Field{Name: "level", Value: level},
				Field{Name: "id", Value: fmt.Sprintf("%d-%d", sliceIdx, i)},
				// Long messages make every stream span many blocks.
				Field{Name: "_msg", Value: pad},
			)
			lr.mustAdd(tenantID, ts, fields)

			if i%10 == 0 {
				// The newest rows of other tenants must be ignored.
				lr.mustAdd(otherTenantID, end, fields)
			}
		}
		s.MustAddRows(lr)
		PutLogRows(lr)
		s.DebugFlush()
	}

	// The results must be correct for various queries.
	for _, opts := range []string{"", "options(parallel_readers=1)", "options(parallel_readers=3)", "options(time_offset=1h)"} {
		for _, filter := range []string{"*", "level:error", `{app="app-1"}`, `{app="app-2"} level:error`} {
			for _, sortPipe := range []string{"sort by (_time) desc limit 1", "sort by (_time desc) limit 7", "sort by (_time) desc offset 3 limit 50", "first 20 by (_time desc)", "last 20 by (_time)"} {
				checkTimeSortedNQuery(t, s, tenantID, start, end, fmt.Sprintf("%s %s | %s", opts, filter, sortPipe), true)
			}
			for _, sortPipe := range []string{"sort by (_time) limit 1", "sort by (_time) offset 3 limit 50", "first 20 by (_time)", "last 20 by (_time desc)"} {
				checkTimeSortedNQuery(t, s, tenantID, start, end, fmt.Sprintf("%s %s | %s", opts, filter, sortPipe), false)
			}
		}
	}

	// The time range of the query ends or starts at the middle of a partition, so the rows outside the time range must be ignored.
	middleNewer := (end-nsecsPerDay)/nsecsPerDay*nsecsPerDay + nsecsPerDay/2
	middleOlder := (start+nsecsPerDay)/nsecsPerDay*nsecsPerDay + nsecsPerDay/2
	checkTimeSortedNQuery(t, s, tenantID, start, middleNewer, "* | sort by (_time desc) limit 10", true)
	checkTimeSortedNQuery(t, s, tenantID, middleOlder, end, "* | sort by (_time) limit 10", false)

	// The following queries need a small part of the rows, which are spread among many blocks,
	// so they must skip blocks in addition to returning correct results.
	f := func(q string, isDesc bool) {
		t.Helper()

		// A single reader processes blocks in the order they are scheduled, so the threshold is updated before the next blocks are scheduled.
		// With multiple readers, all the blocks may be scheduled before the threshold is updated if the readers are slow.
		q = "options(parallel_readers=1) " + q

		blocks, blocksExpected := checkTimeSortedNQuery(t, s, tenantID, start, end, q, isDesc)
		if blocks >= blocksExpected {
			t.Fatalf("expecting skipped blocks for [%s]; got %d blocks; want less than %d blocks", q, blocks, blocksExpected)
		}
	}

	f("* | sort by (_time desc) limit 10", true)
	f("* | sort by (_time) limit 10", false)
	f("* | first 10 by (_time desc)", true)
	f("* | last 10 by (_time)", true)

	// pipes in front of the sort pipe
	f("* | filter level:error | fields _time, id, app | sort by (_time desc) limit 10", true)
	f("* | format '<app>' as x | sort by (_time) limit 10", false)

	// unpack_json converts _time to a string column without changing its values
	f("* | unpack_json | sort by (_time desc) limit 10", true)
	f("* | unpack_json | sort by (_time) limit 10", false)

	// time_add shifts _time values by a fixed offset
	f("* | time_add 1h | sort by (_time desc) limit 10", true)
	f("* | time_add -1h | sort by (_time) limit 10", false)

	// pipes after the sort pipe
	f("* | sort by (_time desc) limit 10 | fields _time, id", true)
	f("* | sort by (_time desc) limit 10 rank as position | filter position:<5", true)
}

func TestStorageRunQuery_TimeSortedN_OverlappingParts(t *testing.T) {
	s := MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 7 * 24 * time.Hour})
	defer s.MustClose()

	tenantID := TenantID{AccountID: 1, ProjectID: 2}
	start := time.Now().Add(-2 * 24 * time.Hour).Truncate(24 * time.Hour).UnixNano()
	end := start + nsecsPerHour

	// addPart adds a part with rows for the given minutes since the start.
	addPart := func(minutes ...int64) {
		lr := GetLogRows([]string{"app"}, nil, nil, nil, "")
		for _, m := range minutes {
			for app := range 3 {
				for i := range 10 {
					ts := start + m*60*nsecsPerSecond + int64(i*3+app)*nsecsPerSecond
					fields := []Field{
						{Name: "app", Value: fmt.Sprintf("app-%d", app)},
						{Name: "id", Value: fmt.Sprintf("%d-%d-%d", m, app, i)},
					}
					lr.mustAdd(tenantID, ts, fields)
				}
			}
		}
		s.MustAddRows(lr)
		PutLogRows(lr)
		s.DebugFlush()
	}

	// The part with the widest time range contains the oldest and the newest rows,
	// while the other parts contain rows inside its time range.
	// The search must not stop at these parts before searching the wide part.
	addPart(5, 6, 7, 15, 23, 24, 25)
	addPart(8, 9)
	addPart(10, 11, 12)
	addPart(18, 19, 20)
	addPart(21, 22)

	for _, opts := range []string{"", "options(parallel_readers=1)"} {
		checkTimeSortedNQuery(t, s, tenantID, start, end, opts+" * | sort by (_time desc) limit 5", true)
		checkTimeSortedNQuery(t, s, tenantID, start, end, opts+" * | sort by (_time) limit 5", false)
	}
}

func TestStorageRunQuery_TimeSortedN_ManyStreams(t *testing.T) {
	s := MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 7 * 24 * time.Hour})
	defer s.MustClose()

	tenantID := TenantID{AccountID: 1, ProjectID: 2}
	otherTenantID := TenantID{AccountID: 3, ProjectID: 4}

	end := time.Now().Add(-time.Hour).Truncate(time.Hour).UnixNano()
	start := end - nsecsPerHour

	// Every part contains thousands of streams, so its block headers are split among multiple index blocks.
	rnd := rand.New(rand.NewSource(1))
	for part := range 3 {
		lr := GetLogRows([]string{"app"}, nil, nil, nil, "")
		for app := range 4000 {
			for i := range 4 {
				ts := start + rnd.Int63n(end-start)
				fields := []Field{
					{Name: "app", Value: fmt.Sprintf("app-%d", app)},
					{Name: "id", Value: fmt.Sprintf("%d-%d-%d", part, app, i)},
				}
				lr.mustAdd(tenantID, ts, fields)
				if app%3 == 0 {
					lr.mustAdd(otherTenantID, ts, fields)
				}
			}
		}
		s.MustAddRows(lr)
		PutLogRows(lr)
		s.DebugFlush()
	}

	checkTimeSortedNQuery(t, s, tenantID, start, end, `{app=~"app-(1|1000|2001|3999)"} | sort by (_time desc) limit 4`, true)
	checkTimeSortedNQuery(t, s, tenantID, start, end, `{app=~"app-(1|1000|2001|3999)"} | sort by (_time) offset 2 limit 4`, false)
	checkTimeSortedNQuery(t, s, tenantID, start, end, `* | sort by (_time desc) limit 5`, true)
}

type timeSortedNTestRow struct {
	timestamp int64
	id        string
}

// checkTimeSortedNQuery verifies that q returns the same rows as the same query without the time-sorted N results optimization.
//
// It returns the number of blocks processed by q and by the query without the optimization.
func checkTimeSortedNQuery(t *testing.T, s *Storage, tenantID TenantID, start, end int64, q string, isDesc bool) (uint64, uint64) {
	t.Helper()

	// The `limit` pipe in front of the `sort`, `first` or `last` pipe disables the optimization without changing the results.
	n := strings.LastIndex(q, "| sort ")
	if n < 0 {
		n = max(strings.LastIndex(q, "| first "), strings.LastIndex(q, "| last "))
	}
	if n < 0 {
		t.Fatalf("missing sort, first or last pipe in [%s]", q)
	}
	qExpected := q[:n] + "| limit 1000000000 " + q[n:]

	rows, blocks := runTimeSortedNQuery(t, s, tenantID, start, end, q)
	rowsExpected, blocksExpected := runTimeSortedNQuery(t, s, tenantID, start, end, qExpected)
	if len(rowsExpected) == 0 {
		t.Fatalf("missing rows for [%s]", qExpected)
	}

	sortRows := func(a []timeSortedNTestRow) {
		slices.SortFunc(a, func(x, y timeSortedNTestRow) int {
			if n := cmp.Compare(x.timestamp, y.timestamp); n != 0 {
				if isDesc {
					return -n
				}
				return n
			}
			return strings.Compare(x.id, y.id)
		})
	}
	sortRows(rows)
	sortRows(rowsExpected)

	if len(rows) != len(rowsExpected) {
		t.Fatalf("unexpected number of rows for [%s]; got %d; want %d", q, len(rows), len(rowsExpected))
	}

	// Rows with the first and the last timestamps may differ, since `offset` and `limit` may cut any of the rows with these timestamps.
	first, last := rowsExpected[0].timestamp, rowsExpected[len(rowsExpected)-1].timestamp
	for i := range rows {
		r, rExpected := rows[i], rowsExpected[i]
		if r.timestamp != rExpected.timestamp {
			t.Fatalf("unexpected timestamp at row #%d for [%s]; got %d; want %d", i, q, r.timestamp, rExpected.timestamp)
		}
		if r.timestamp != first && r.timestamp != last && r.id != rExpected.id {
			t.Fatalf("unexpected id at row #%d for [%s]; got %q; want %q", i, q, r.id, rExpected.id)
		}
	}

	return blocks, blocksExpected
}

func runTimeSortedNQuery(t *testing.T, s *Storage, tenantID TenantID, start, end int64, qStr string) ([]timeSortedNTestRow, uint64) {
	t.Helper()

	q, err := ParseQueryAtTimestamp(qStr, end)
	if err != nil {
		t.Fatalf("cannot parse [%s]: %s", qStr, err)
	}
	q.AddTimeFilter(start, end)
	qs := &QueryStats{}
	qctx := NewQueryContext(context.Background(), qs, []TenantID{tenantID}, q, false, nil)

	var rows []timeSortedNTestRow
	writeBlock := func(_ uint, db *DataBlock) {
		timestamps, ok := db.GetTimestamps(nil)
		if !ok {
			panic(fmt.Errorf("missing _time column in the results of [%s]", qStr))
		}
		ids := db.GetColumnByName("id")
		for i, ts := range timestamps {
			rows = append(rows, timeSortedNTestRow{
				timestamp: ts,
				id:        ids.Values[i],
			})
		}
	}
	if err := s.RunQuery(qctx, writeBlock); err != nil {
		t.Fatalf("unexpected error for [%s]: %s", qStr, err)
	}
	return rows, qs.BlocksProcessed
}

func getTimeSortedNTestPipeSort(p pipe) *pipeSort {
	switch t := p.(type) {
	case *pipeSort:
		return t
	case *pipeFirst:
		return t.ps
	case *pipeLast:
		return t.ps
	default:
		panic(fmt.Errorf("BUG: unexpected pipe %T", p))
	}
}
