package filecollector

import (
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/flagutil"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlagent/tail"
)

func newTestMultilineProcessor(storage *testLogRowsStorage, startRe string, maxLines, maxBytes int) *multilineProcessor {
	p := newLineProcessor(0, "test.log", storage)
	mc := &multilineConfig{
		startRe:  regexp.MustCompile(startRe),
		maxLines: maxLines,
		maxBytes: maxBytes,
		timeout:  time.Hour,
	}
	return newMultilineProcessor(p, mc, "test.log")
}

func TestMultilineProcessor(t *testing.T) {
	f := func(startRe string, maxLines, maxBytes int, in []string, commitsExpected []tail.Commit, rowsExpected []string) {
		t.Helper()

		storage := newTestLogRowsStorage()
		mp := newTestMultilineProcessor(storage, startRe, maxLines, maxBytes)
		var commits []tail.Commit
		for _, s := range in {
			commits = append(commits, mp.TryAddLine([]byte(s)))
		}
		if !mp.Flush(true) {
			t.Fatalf("Flush must return true")
		}
		mp.MustClose()

		if !slices.Equal(commits, commitsExpected) {
			t.Fatalf("unexpected commits;\ngot:\n%v\nwant:\n%v", commits, commitsExpected)
		}
		if !slices.Equal(storage.logRows, rowsExpected) {
			t.Fatalf("unexpected log rows;\ngot:\n%s\nwant:\n%s", strings.Join(storage.logRows, "\n"), strings.Join(rowsExpected, "\n"))
		}
	}

	const (
		none   = tail.CommitNone
		before = tail.CommitBeforeLine
		line   = tail.CommitLine
	)

	// PHP errors with stack traces
	phpStartRe := `^\[\d{2}-\w{3}-\d{4} `
	in := []string{
		`[02-Dec-2026 15:00:00 UTC] PHP Fatal error:  Uncaught RuntimeException: boom in /app/Hook.php:12`,
		`Stack trace:`,
		`#0 /app/Worker.php(40): App\Hook->handle()`,
		`#1 {main}`,
		`  thrown in /app/Hook.php on line 12`,
		`[02-Dec-2026 15:00:01 UTC] PHP Warning:  Undefined variable $foo in /app/Hook.php on line 20`,
		`[02-Dec-2026 15:00:02 UTC] PHP Fatal error:  Uncaught Error: bar in /app/Queue.php:7`,
		`Stack trace:`,
		`#0 {main}`,
	}
	commitsExpected := []tail.Commit{before, none, none, none, none, before, before, none, none}
	rowsExpected := []string{
		`{"_msg":"[02-Dec-2026 15:00:00 UTC] PHP Fatal error:  Uncaught RuntimeException: boom in /app/Hook.php:12\nStack trace:\n#0 /app/Worker.php(40): App\\Hook->handle()\n#1 {main}\n  thrown in /app/Hook.php on line 12","file":"test.log"}`,
		`{"_msg":"[02-Dec-2026 15:00:01 UTC] PHP Warning:  Undefined variable $foo in /app/Hook.php on line 20","file":"test.log"}`,
		`{"_msg":"[02-Dec-2026 15:00:02 UTC] PHP Fatal error:  Uncaught Error: bar in /app/Queue.php:7\nStack trace:\n#0 {main}","file":"test.log"}`,
	}
	f(phpStartRe, 1000, 256*1024, in, commitsExpected, rowsExpected)

	// Lines before the first matching line are joined into a separate log entry
	in = []string{"foo", "bar", "START baz", "qux"}
	commitsExpected = []tail.Commit{before, none, before, none}
	rowsExpected = []string{
		`{"_msg":"foo\nbar","file":"test.log"}`,
		`{"_msg":"START baz\nqux","file":"test.log"}`,
	}
	f(`^START`, 1000, 256*1024, in, commitsExpected, rowsExpected)

	// Empty lines inside a log entry are kept, while trailing and leading empty lines are skipped
	in = []string{"", "START foo", "", "bar", "", "", "START baz"}
	commitsExpected = []tail.Commit{line, before, none, none, none, none, before}
	rowsExpected = []string{
		`{"_msg":"START foo\n\nbar","file":"test.log"}`,
		`{"_msg":"START baz","file":"test.log"}`,
	}
	f(`^START`, 1000, 256*1024, in, commitsExpected, rowsExpected)

	// Trailing empty lines with CRLF line endings are skipped
	in = []string{"START foo\r", "bar\r", "\r", "START baz\r"}
	commitsExpected = []tail.Commit{before, none, none, before}
	rowsExpected = []string{
		`{"_msg":"START foo\r\nbar","file":"test.log"}`,
		`{"_msg":"START baz","file":"test.log"}`,
	}
	f(`^START`, 1000, 256*1024, in, commitsExpected, rowsExpected)

	// The maximum number of lines per log entry
	in = []string{"START foo", "1", "2", "3", "4", "START bar"}
	commitsExpected = []tail.Commit{before, none, none, before, none, before}
	rowsExpected = []string{
		`{"_msg":"START foo\n1\n2","file":"test.log"}`,
		`{"_msg":"3\n4","file":"test.log"}`,
		`{"_msg":"START bar","file":"test.log"}`,
	}
	f(`^START`, 3, 256*1024, in, commitsExpected, rowsExpected)

	// The maximum size of a log entry
	in = []string{"START", "1234", "5678", "90"}
	commitsExpected = []tail.Commit{before, none, before, none}
	rowsExpected = []string{
		`{"_msg":"START\n1234","file":"test.log"}`,
		`{"_msg":"5678\n90","file":"test.log"}`,
	}
	f(`^START`, 1000, len("START\n1234"), in, commitsExpected, rowsExpected)

	// A single line exceeding the maximum size isn't split
	in = []string{"START 1234567890", "foo"}
	commitsExpected = []tail.Commit{before, before}
	rowsExpected = []string{
		`{"_msg":"START 1234567890","file":"test.log"}`,
		`{"_msg":"foo","file":"test.log"}`,
	}
	f(`^START`, 1000, 5, in, commitsExpected, rowsExpected)

	// Pretty-printed JSON log entries are parsed after joining
	in = []string{`{`, `  "msg": "foo",`, `  "level": "error"`, `}`, `{"msg":"bar"}`}
	commitsExpected = []tail.Commit{before, none, none, none, before}
	rowsExpected = []string{
		`{"_msg":"foo","level":"error","file":"test.log"}`,
		`{"_msg":"bar","file":"test.log"}`,
	}
	f(`^\{`, 1000, 256*1024, in, commitsExpected, rowsExpected)
}

// TestMultilineStartRegexpComma verifies the way to match a comma, which is documented for -fileCollector.multilineStartRegexp.
func TestMultilineStartRegexpComma(t *testing.T) {
	var a flagutil.ArrayString
	s := `^\d{2}:\d{2}:\d{2}[,]\d{3} `
	if err := a.Set(s); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if !slices.Equal(a, []string{s}) {
		t.Fatalf("unexpected values; got %q; want %q", a, []string{s})
	}
}

func TestMultilineProcessorFlush(t *testing.T) {
	storage := newTestLogRowsStorage()
	mp := newTestMultilineProcessor(storage, `^START`, 1000, 256*1024)

	verifyRows := func(rowsExpected []string) {
		t.Helper()
		if !slices.Equal(storage.logRows, rowsExpected) {
			t.Fatalf("unexpected log rows;\ngot:\n%q\nwant:\n%q", storage.logRows, rowsExpected)
		}
	}
	verifyFlush := func(force, resultExpected bool) {
		t.Helper()
		if result := mp.Flush(force); result != resultExpected {
			t.Fatalf("unexpected Flush(%v) result; got %v; want %v", force, result, resultExpected)
		}
	}
	// passTimeout simulates that multilineConfig.timeout passed since the first Flush call after the last line.
	passTimeout := func() {
		mp.idleStart = time.Now().Add(-mp.mc.timeout)
	}

	mp.TryAddLine([]byte("START foo"))
	mp.TryAddLine([]byte("bar"))

	// Flush keeps the pending log entry until the timeout passes, since the next lines of the log entry may be written soon.
	verifyFlush(false, false)
	verifyRows(nil)

	// A new line resets the timeout.
	passTimeout()
	mp.TryAddLine([]byte("baz"))
	verifyFlush(false, false)
	verifyRows(nil)

	// Flush sends the pending log entry after the timeout.
	passTimeout()
	verifyFlush(false, true)
	rowsExpected := []string{`{"_msg":"START foo\nbar\nbaz","file":"test.log"}`}
	verifyRows(rowsExpected)

	// Flush without the pending log entry doesn't wait for the timeout.
	verifyFlush(false, true)

	// The line following the flushed log entry starts a new log entry.
	if c := mp.TryAddLine([]byte("qux")); c != tail.CommitBeforeLine {
		t.Fatalf("unexpected commit for the first line after Flush; got %v; want %v", c, tail.CommitBeforeLine)
	}

	// Forced Flush sends the pending log entry without waiting for the timeout.
	verifyFlush(true, true)
	rowsExpected = append(rowsExpected, `{"_msg":"qux","file":"test.log"}`)
	verifyRows(rowsExpected)

	// MustClose drops the pending log entry, since it is read again after restart.
	mp.TryAddLine([]byte("START quux"))
	mp.MustClose()
	verifyRows(rowsExpected)
}
