package logstorage

import (
	"reflect"
	"testing"
)

func TestParseStatsHistogramSuccess(t *testing.T) {
	f := func(pipeStr string) {
		t.Helper()
		expectParseStatsFuncSuccess(t, pipeStr)
	}

	f(`histogram(foo)`)
}

func TestParseStatsHistogramFailure(t *testing.T) {
	f := func(pipeStr string) {
		t.Helper()
		expectParseStatsFuncFailure(t, pipeStr)
	}

	f(`histogram`)
	f(`histogram()`)
	f(`histogram(*)`)
	f(`histogram(a*)`)
	f(`histogram(a, b)`)
	f(`histogram(a) abc`)
}

func TestStatsHistogram(t *testing.T) {
	f := func(pipeStr string, rows, rowsExpected [][]Field) {
		t.Helper()
		expectPipeResults(t, pipeStr, rows, rowsExpected)
	}

	f("stats histogram(a) as x", [][]Field{
		{
			{"_msg", `abc`},
			{"a", `2`},
			{"b", `3`},
		},
		{
			{"_msg", `def`},
			{"a", `1.9`},
		},
		{
			{"a", `3.05`},
			{"b", `54`},
		},
	}, [][]Field{
		{
			{"x", `[{"vmrange":"1.896e+00...2.154e+00","hits":2},{"vmrange":"2.783e+00...3.162e+00","hits":1}]`},
		},
	})
}

func TestStatsHistogram_ExportImportState(t *testing.T) {
	f := func(shp *statsHistogramProcessor, dataLenExpected int) {
		t.Helper()

		data := shp.exportState(nil, nil)
		dataLen := len(data)
		if dataLen != dataLenExpected {
			t.Fatalf("unexpected len(data); got %d; want %d", dataLen, dataLenExpected)
		}

		var shp2 statsHistogramProcessor
		_, err := shp2.importState(data, nil)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		if !reflect.DeepEqual(shp, &shp2) {
			t.Fatalf("unexpected state imported\ngot\n%#v\nwant\n%#v", &shp2, shp)
		}
	}

	var shp statsHistogramProcessor

	// Zero state
	f(&shp, 1)

	// Non-zero state
	shp = statsHistogramProcessor{
		bucketsMap: map[string]uint64{
			"1.896e+00...2.154e+00": 2344,
			"2.783e+00...3.162e+00": 3289,
		},
	}
	f(&shp, 49)
}

func TestParseStatsPrometheusBucketsSuccess(t *testing.T) {
	expectParseStatsFuncSuccess(t, "prometheus_buckets(foo)")
}

func TestParseStatsPrometheusBucketsFailure(t *testing.T) {
	f := func(pipeStr string) {
		t.Helper()
		expectParseStatsFuncFailure(t, pipeStr)
	}

	f(`prometheus_buckets`)
	f(`prometheus_buckets()`)
	f(`prometheus_buckets(*)`)
	f(`prometheus_buckets(a*)`)
	f(`prometheus_buckets(a, b)`)
	f(`prometheus_buckets(a) abc`)
}

func TestStatsHistogramImportInvalidRange(t *testing.T) {
	f := func(vmrange string) {
		t.Helper()
		src := statsHistogramProcessor{bucketsMap: map[string]uint64{vmrange: 1}}
		var dst statsHistogramProcessor
		if _, err := dst.importState(src.exportState(nil, nil), nil); err == nil {
			t.Fatalf("expected error for range %q", vmrange)
		}
	}

	f("bad")
	f("-1...0")
	f("NaN...1")
	f("1...bad")
	f("2...1")
}

func TestStatsPrometheusBuckets(t *testing.T) {
	expectPipeResults(t, "stats prometheus_buckets(a) as x", [][]Field{
		{{"a", "2"}},
		{{"a", "-2"}},
		{{"a", "0.9"}},
		{{"a", "1.1"}},
		{{"a", "1.9"}},
	}, [][]Field{
		{{"x", `[{"le":"8.799e-01","hits":0},{"le":"1.000e+00","hits":1},{"le":"1.136e+00","hits":2},{"le":"1.896e+00","hits":2},{"le":"2.154e+00","hits":4},{"le":"+Inf","hits":4}]`}},
	})
	expectPipeResults(t, "stats prometheus_buckets(a) as x", [][]Field{
		{{"a", "-1"}},
		{{"a", "abc"}},
	}, [][]Field{
		{{"x", "[]"}},
	})
}

func TestStatsPrometheusBucketsMergeState(t *testing.T) {
	sf := &statsHistogram{funcName: "prometheus_buckets", fieldName: "a"}
	var src, imported, dst statsHistogramProcessor
	src.h.Update(0)
	src.h.Update(2)
	if _, err := imported.importState(src.exportState(nil, nil), nil); err != nil {
		t.Fatal(err)
	}
	imported.h.Update(1e20)
	dst.h.Update(1.9)
	dst.mergeState(nil, sf, &imported)

	var merged statsHistogramProcessor
	if _, err := merged.importState(dst.exportState(nil, nil), nil); err != nil {
		t.Fatal(err)
	}
	merged.bucketsMap["1.000e+00...1.136e+00"] = 0
	got := string(merged.finalizeStats(sf, nil, nil))
	want := `[{"le":"1.000e-09","hits":1},{"le":"1.896e+00","hits":1},{"le":"2.154e+00","hits":3},{"le":"1.000e+18","hits":3},{"le":"+Inf","hits":4}]`
	if got != want {
		t.Fatalf("unexpected buckets; got %s; want %s", got, want)
	}
}
