package filecollector

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestProcessorParseContent(t *testing.T) {
	f := func(in []string, resultsExpected []string) {
		t.Helper()

		storage := newTestLogRowsStorage()
		proc := newProcessor(0, "test.log", storage)
		for _, s := range in {
			proc.TryAddLine([]byte(s))
		}

		expected := strings.Join(resultsExpected, "\n")
		got := strings.Join(storage.logRows, "\n")
		if expected != got {
			t.Errorf("expected:\n%s\ngot:\n%s", expected, got)
		}
	}

	// Empty content
	in := []string{""}
	expected := []string{}
	f(in, expected)

	// Spaces
	in = []string{"", " ", "  "}
	expected = []string{`{"_msg":" ","file":"test.log"}`, `{"_msg":"  ","file":"test.log"}`}
	f(in, expected)

	// JSON content
	in = []string{`{"_msg":"foo bar","file":"test.log"}`}
	expected = []string{`{"_msg":"foo bar","file":"test.log"}`}
	f(in, expected)

	// Started like JSON object, but it is a regular log line
	in = []string{"{foobar}"}
	expected = []string{`{"_msg":"{foobar}","file":"test.log"}`}
	f(in, expected)

	// Non-JSON content
	in = []string{
		`foo`,
		`bar`,
		`buz`,
	}
	expected = []string{
		`{"_msg":"foo","file":"test.log"}`,
		`{"_msg":"bar","file":"test.log"}`,
		`{"_msg":"buz","file":"test.log"}`,
	}
	f(in, expected)
}

func TestProcessorSetTimestamp(t *testing.T) {
	f := func(in string, timestampExpected int64) {
		t.Helper()

		storage := newTestLogRowsStorage()
		proc := newProcessor(0, "test.log", storage)
		proc.TryAddLine([]byte(in))
		proc.MustClose()

		if !reflect.DeepEqual(storage.timestamps, []int64{timestampExpected}) {
			t.Fatalf("unexpected timestamps; expected:\n%d\ngot:\n%v", timestampExpected, storage.timestamps)
		}
	}

	current := time.Now()

	// RFC3339
	in := fmt.Sprintf(`{"_msg":"foo","time":%q}`, current.Format(time.RFC3339))
	expected := current.Unix() * time.Second.Nanoseconds()
	f(in, expected)

	// RFC3339 nano
	in = fmt.Sprintf(`{"_msg":"foo","time":%q}`, current.Format(time.RFC3339Nano))
	expected = current.UnixNano()
	f(in, expected)

	// Unix timestamp
	in = fmt.Sprintf(`{"_msg":"foo","time":%d}`, current.Unix())
	expected = current.Unix() * time.Second.Nanoseconds()
	f(in, expected)

	// Unix timestamp with milliseconds precision
	in = fmt.Sprintf(`{"_msg":"foo","time":%d}`, current.UnixMilli())
	expected = current.UnixMilli() * time.Millisecond.Nanoseconds()
	f(in, expected)

	// Unix timestamp with microseconds precision
	in = fmt.Sprintf(`{"_msg":"foo","time":%d}`, current.UnixMicro())
	expected = current.UnixMicro() * time.Microsecond.Nanoseconds()
	f(in, expected)

	// Unix timestamp with nanosecond precision
	in = fmt.Sprintf(`{"_msg":"foo","time":%d}`, current.UnixNano())
	expected = current.UnixNano()
	f(in, expected)
}

func TestProcessorSetIdenticalTimestamps(t *testing.T) {
	f := func(timestamps, timestampsExpected []int64) {
		t.Helper()

		storage := newTestLogRowsStorage()
		proc := newProcessor(0, "test.log", storage)
		for _, timestamp := range timestamps {
			line := fmt.Sprintf(`{"_msg":"foo","time":%q}`, time.Unix(0, timestamp).UTC().Format(time.RFC3339Nano))
			proc.TryAddLine([]byte(line))
		}
		proc.MustClose()

		if !reflect.DeepEqual(storage.timestamps, timestampsExpected) {
			t.Fatalf("unexpected timestamps; expected:\n%v\ngot:\n%v", timestampsExpected, storage.timestamps)
		}
	}

	ts := time.Date(2026, 12, 9, 10, 0, 0, 5e8, time.UTC).UnixNano()
	const ms = 1e6
	const sec = 1e9

	// Distinct increasing timestamps are kept as is
	f([]int64{ts, ts + 1, ts + ms}, []int64{ts, ts + 1, ts + ms})

	// Identical timestamps
	f([]int64{ts, ts, ts}, []int64{ts, ts + 1, ts + 2})

	// Many identical timestamps
	var in, expected []int64
	for n := range int64(100) {
		in = append(in, ts)
		expected = append(expected, ts+n)
	}
	f(in, expected)

	// Identical timestamps followed by the timestamp, which is smaller than the previous raised timestamp
	f([]int64{ts, ts, ts, ts + 1}, []int64{ts, ts + 1, ts + 2, ts + 3})

	// Identical timestamps followed by bigger timestamp
	f([]int64{ts, ts, ts + ms}, []int64{ts, ts + 1, ts + ms})

	// Timestamp shifted back in time by less than maxTimestampShift
	f([]int64{ts, ts - ms + 1}, []int64{ts, ts + 1})

	// Timestamp shifted back in time by maxTimestampShift
	f([]int64{ts, ts - ms}, []int64{ts, ts - ms})

	// Timestamp shifted back in time by a second
	f([]int64{ts, ts - sec, ts - sec}, []int64{ts, ts - sec, ts - sec + 1})
}

// testLogRowsStorage implements insertutil.LogRowsStorage interface.
type testLogRowsStorage struct {
	logRows    []string
	timestamps []int64
}

func newTestLogRowsStorage() *testLogRowsStorage {
	return &testLogRowsStorage{}
}

// MustAddRows implements insertutil.LogRowsStorage interface
func (s *testLogRowsStorage) MustAddRows(lr *logstorage.LogRows) {
	lr.ForEachRow(func(_ uint64, r *logstorage.InsertRow) {
		row := logstorage.MarshalFieldsToJSON(nil, r.Fields)
		s.logRows = append(s.logRows, string(row))
		s.timestamps = append(s.timestamps, r.Timestamp)
	})
}

// CanWriteData implements insertutil.LogRowsStorage interface
func (s *testLogRowsStorage) CanWriteData() error {
	return nil
}
