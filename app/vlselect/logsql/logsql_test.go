package logsql

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestParseExtraFilters_Success(t *testing.T) {
	f := func(s, resultExpected string) {
		t.Helper()

		f, err := parseExtraFilters(s)
		if err != nil {
			t.Fatalf("unexpected error in parseExtraFilters: %s", err)
		}
		result := f.String()
		if result != resultExpected {
			t.Fatalf("unexpected result\ngot\n%s\nwant\n%s", result, resultExpected)
		}
	}

	f("", "")

	// JSON string
	f(`{"foo":"bar"}`, `foo:=bar`)
	f(`{"foo":["bar","baz"]}`, `foo:in(bar,baz)`)
	f(`{"z":"=b ","c":["d","e,"],"a":[],"_msg":"x"}`, `z:="=b " c:in(d,"e,") =x`)

	// LogsQL filter
	f(`foobar`, `foobar`)
	f(`foo:bar`, `foo:bar`)
	f(`foo:(bar or baz) error _time:5m {"foo"=bar,baz="z"}`, `{foo="bar",baz="z"} (foo:bar or foo:baz) error _time:5m`)
}

func TestParseExtraFilters_Failure(t *testing.T) {
	f := func(s string) {
		t.Helper()

		_, err := parseExtraFilters(s)
		if err == nil {
			t.Fatalf("expecting non-nil error")
		}
	}

	// Invalid JSON
	f(`{"foo"}`)
	f(`[1,2]`)
	f(`{"foo":[1]}`)

	// Invalid LogsQL filter
	f(`foo:(bar`)

	// excess pipe
	f(`foo | count()`)

	// The arg length exceeds -search.maxQueryLen.
	f(strings.Repeat("a", maxQueryLen.IntN()+1))
}

func TestParseExtraStreamFilters_Success(t *testing.T) {
	f := func(s, resultExpected string) {
		t.Helper()

		f, err := parseExtraStreamFilters(s)
		if err != nil {
			t.Fatalf("unexpected error in parseExtraStreamFilters: %s", err)
		}
		result := f.String()
		if result != resultExpected {
			t.Fatalf("unexpected result;\ngot\n%s\nwant\n%s", result, resultExpected)
		}
	}

	f("", "")

	// JSON string
	f(`{"foo":"bar"}`, `{foo="bar"}`)
	f(`{"foo":["bar","baz"]}`, `{foo=~"bar|baz"}`)
	f(`{"z":"b","c":["d","e|\""],"a":[],"_msg":"x"}`, `{z="b",c=~"d|e\\|\"",_msg="x"}`)

	// LogsQL filter
	f(`foobar`, `foobar`)
	f(`foo:bar`, `foo:bar`)
	f(`foo:(bar or baz) error _time:5m {"foo"=bar,baz="z"}`, `{foo="bar",baz="z"} (foo:bar or foo:baz) error _time:5m`)
}

func TestParseExtraStreamFilters_Failure(t *testing.T) {
	f := func(s string) {
		t.Helper()

		_, err := parseExtraStreamFilters(s)
		if err == nil {
			t.Fatalf("expecting non-nil error")
		}
	}

	// Invalid JSON
	f(`{"foo"}`)
	f(`[1,2]`)
	f(`{"foo":[1]}`)

	// Invalid LogsQL filter
	f(`foo:(bar`)

	// excess pipe
	f(`foo | count()`)

	// The arg length exceeds -search.maxQueryLen.
	f(strings.Repeat("a", maxQueryLen.IntN()+1))
}

func TestGetStringSliceFromRequest(t *testing.T) {
	f := func(query, body string, resultExpected []string) {
		t.Helper()

		r := httptest.NewRequest(http.MethodPost, "/select/logsql/query?"+query, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if err := r.ParseForm(); err != nil {
			t.Fatalf("cannot parse form: %s", err)
		}

		result, err := getStringSliceFromRequest(r, "hidden_fields_filters")
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(result, resultExpected) {
			t.Fatalf("unexpected result\ngot\n%q\nwant\n%q", result, resultExpected)
		}
	}

	f("", "", nil)
	f("hidden_fields_filters=foo,bar*", "", []string{"foo", "bar*"})
	f("", `hidden_fields_filters=["foo","bar*"]`, []string{"foo", "bar*"})

	// The args from the body cannot override the args from the query string.
	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1848
	f("hidden_fields_filters=secret", "hidden_fields_filters=", []string{"secret"})
	f("hidden_fields_filters=secret", "hidden%5Ffields%5Ffilters=", []string{"secret"})
	f("hidden_fields_filters=secret", "hidden_fields_filters=foo", []string{"foo", "secret"})
}

func TestTailProcessorWriteBlock_Success(t *testing.T) {
	// Test that tailProcessor.writeBlock() accumulates rows up to the limit
	f := func(rowsPerBlock []int) {
		t.Helper()

		tp := newTailProcessor(func() {}, false)
		rowsExpected := 0
		for _, n := range rowsPerBlock {
			tp.writeBlock(0, newTestDataBlock(n))
			rowsExpected += n
		}

		rows, err := tp.getTailRows()
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if len(rows) != rowsExpected {
			t.Fatalf("unexpected number of rows; got %d; want %d", len(rows), rowsExpected)
		}
	}

	f([]int{1})
	f([]int{maxRowsPerTailQuery})
	f([]int{maxRowsPerTailQuery / 2, maxRowsPerTailQuery / 2})

	// Test that the limit is applied per query
	tp := newTailProcessor(func() {}, false)
	for range 2 {
		tp.writeBlock(0, newTestDataBlock(maxRowsPerTailQuery))
		if _, err := tp.getTailRows(); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
	}
}

func TestTailProcessorWriteBlock_Failure(t *testing.T) {
	// Test that tailProcessor.writeBlock() cancels the query when rows exceed the limit
	f := func(rowsPerBlock []int) {
		t.Helper()

		canceled := false
		tp := newTailProcessor(func() { canceled = true }, false)
		for _, n := range rowsPerBlock {
			tp.writeBlock(0, newTestDataBlock(n))
		}

		if _, err := tp.getTailRows(); err == nil {
			t.Fatalf("expecting non-nil error")
		}
		if !canceled {
			t.Fatalf("expecting canceled query")
		}
	}

	// A single block exceeds the limit
	f([]int{maxRowsPerTailQuery + 1})

	// Multiple blocks exceed the limit
	f([]int{maxRowsPerTailQuery, 1})
}

func newTestDataBlock(rowsCount int) *logstorage.DataBlock {
	timestamps := make([]string, rowsCount)
	for i := range timestamps {
		timestamps[i] = "2025-01-01T00:00:00Z"
	}

	var db logstorage.DataBlock
	db.SetColumns([]logstorage.BlockColumn{
		{
			Name:   "_time",
			Values: timestamps,
		},
	})
	return &db
}

func TestTailProcessorGetTailRows(t *testing.T) {
	tp := newTailProcessor(func() {}, false)

	const streamA = "test-stream-a"
	const streamB = "test-stream-b"
	const ts = int64(1e9)

	row := func(timestamp int64, msg string) logRow {
		return logRow{
			timestamp: timestamp,
			fields:    []logstorage.Field{{Name: "_msg", Value: msg}},
		}
	}

	f := func(streamID string, input []logRow, wantMsgs ...string) {
		t.Helper()
		tp.perStreamRows[streamID] = input
		got, err := tp.getTailRows()
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		var gotMsgs []string
		for _, r := range got {
			for _, field := range r {
				if field.Name == "_msg" {
					gotMsgs = append(gotMsgs, field.Value)
				}
			}
		}
		if !slices.Equal(gotMsgs, wantMsgs) {
			t.Fatalf("got msgs %v; want %v", gotMsgs, wantMsgs)
		}
	}

	// First time: row A is emitted.
	f(streamA, []logRow{row(ts, "A")}, "A")

	// Same timestamp, new content: A is deduped, B is emitted.
	f(streamA, []logRow{row(ts, "A"), row(ts, "B")}, "B")

	// Both seen now: nothing emitted.
	f(streamA, []logRow{row(ts, "A"), row(ts, "B")})

	// Empty input: nothing emitted.
	f(streamA, nil)

	// Multiple new timestamps, unsorted input: emitted in chronological order.
	f(streamA, []logRow{row(ts+2, "D"), row(ts+1, "C")}, "C", "D")

	// Boundary is now ts+2 with D seen: A is dropped (older), D is dropped (duplicate).
	f(streamA, []logRow{row(ts, "A"), row(ts+2, "D")})

	// D with an extra empty field: dropped (duplicate).
	f(streamA, []logRow{{
		timestamp: ts + 2,
		fields:    []logstorage.Field{{Name: "_msg", Value: "D"}, {Name: "foo", Value: ""}},
	}})

	// Per-stream state: streamB emits A even though streamA already deduped it.
	f(streamB, []logRow{row(ts, "A")}, "A")

	// streamA is unaffected by streamB and still drops its boundary row D.
	f(streamA, []logRow{row(ts+2, "D")})
}

func TestParseHistogramRowsLEConflict(t *testing.T) {
	labels := []logstorage.Field{
		{Name: "exported_le", Value: "a"},
		{Name: "le", Value: "b"},
		{Name: "exported_exported_le", Value: "c"},
	}
	got := parseHistogramRows("size", labels, 123, `[{"le":"1","hits":2}]`)
	want := []logstorage.Field{
		{Name: "exported_le", Value: "a"},
		{Name: "exported_exported_exported_le", Value: "b"},
		{Name: "exported_exported_le", Value: "c"},
		{Name: "le", Value: "1"},
	}
	if len(got) != 1 || !reflect.DeepEqual(got[0].Labels, want) {
		t.Fatalf("got rows %#v; want one row with labels %#v", got, want)
	}
	if labels[1].Name != "le" {
		t.Fatalf("modified shared labels: %#v", labels)
	}
	got = parseHistogramRows("size", labels, 123, `[{"vmrange":"1...2","hits":2}]`)
	if len(got) != 1 || got[0].Labels[1].Name != "le" {
		t.Fatalf("unexpected vmrange rows: %#v", got)
	}
}

func TestParseHistogramRows(t *testing.T) {
	f := func(v string, want []statsRow) {
		t.Helper()
		got := parseHistogramRows("size", []logstorage.Field{{Name: "host", Value: "a"}}, 123, v)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("parseHistogramRows(%q) = %#v; want %#v", v, got, want)
		}
	}
	f("[]", []statsRow{})
	f("0", nil)
	f(`[{"le":"1"}]`, nil)
	f(`[{"le":"1","hits":0},{"le":"+Inf"}]`, nil)
	f(`[{"le":"1","hits":null}]`, nil)
	f(`[{"le":"1","hits":0}]`, []statsRow{{
		Name:      "size_bucket",
		Labels:    []logstorage.Field{{Name: "host", Value: "a"}, {Name: "le", Value: "1"}},
		Timestamp: 123,
		Value:     "0",
	}})
	f(`[{"vmrange":"1...2","hits":3}]`, []statsRow{{
		Name:      "size_bucket",
		Labels:    []logstorage.Field{{Name: "host", Value: "a"}, {Name: "vmrange", Value: "1...2"}},
		Timestamp: 123,
		Value:     "3",
	}})
}
