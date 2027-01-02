package tests

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

func TestLiveTailing_Success(t *testing.T) {
	testSingleAndCluster(t, testLiveTailing_Success)
}

func testLiveTailing_Success(t *testing.T, sut *apptest.Vlinstance) {
	// ingest returns the live tailing line for the ingested log
	ingest := func(msg string) string {
		t.Helper()

		ts := time.Now().UTC().Format(time.RFC3339Nano)
		sut.JSONLineWrite(t, []string{fmt.Sprintf(`{"_msg":%q,"_time":%q}`, msg, ts)}, apptest.IngestOpts{})
		sut.ForceFlush(t)
		return fmt.Sprintf(`{"_time":%q,"_msg":%q}`, ts, msg)
	}

	lineOld := ingest("foo")

	// zero offset returns the newly ingested logs without the default 5s delay
	ltr := sut.LiveTail(t, "* | fields _time, _msg", apptest.LiveTailOpts{
		Offset: "0s",
	})
	defer ltr.Close()
	if ltr.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d; want %d", ltr.StatusCode, http.StatusOK)
	}

	f := func(lineExpected string) {
		t.Helper()

		line := ltr.NextLine(t)
		if line != lineExpected {
			t.Fatalf("unexpected line\ngot\n%s\nwant\n%s", line, lineExpected)
		}
	}

	// live tailing starts with the recently ingested logs
	f(lineOld)

	// then it returns the newly ingested logs without repeating the already returned logs
	lineNew := ingest("bar")
	f(lineNew)
}

func TestLiveTailing_TooManyLogs(t *testing.T) {
	testSingleAndCluster(t, testLiveTailing_TooManyLogs)
}

func testLiveTailing_TooManyLogs(t *testing.T, sut *apptest.Vlinstance) {
	// live tailing can select up to 10000 logs per query
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	records := make([]string, 10_001)
	for i := range records {
		records[i] = fmt.Sprintf(`{"_msg":"foo","_time":%q}`, ts)
	}
	sut.JSONLineWrite(t, records, apptest.IngestOpts{})
	sut.ForceFlush(t)

	// the error is returned with the proper status code before streaming the results
	ltr := sut.LiveTail(t, "*", apptest.LiveTailOpts{
		Offset: "0s",
	})
	defer ltr.Close()
	if ltr.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected status %d; want %d", ltr.StatusCode, http.StatusBadRequest)
	}
	if line := ltr.NextLine(t); !strings.Contains(line, "the query matches too many logs") {
		t.Fatalf("unexpected response:\n%s", line)
	}
}

func TestLiveTailing_TimeField(t *testing.T) {
	testSingleAndCluster(t, testLiveTailing_TimeField)
}

func testLiveTailing_TimeField(t *testing.T, sut *apptest.Vlinstance) {
	// Reject queries that remove _time even when no logs match.
	f := func(query string) {
		t.Helper()

		ltr := sut.LiveTail(t, query, apptest.LiveTailOpts{})
		defer ltr.Close()
		if ltr.StatusCode != http.StatusBadRequest {
			t.Fatalf("unexpected status for %q; got %d; want %d", query, ltr.StatusCode, http.StatusBadRequest)
		}
		if line := ltr.NextLine(t); !strings.Contains(line, "must return the _time field for live tailing") {
			t.Fatalf("unexpected response for %q: %s", query, line)
		}
	}
	f("* | fields _msg")
	f("* | fields _msg | filter _msg:*")
	f("* | delete _time")

	// A later pipe can restore _time.
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	sut.JSONLineWrite(t, []string{fmt.Sprintf(`{"_time":%q,"ts":%q,"_msg":"test"}`, ts, ts)}, apptest.IngestOpts{})
	sut.ForceFlush(t)

	ltr := sut.LiveTail(t, "* | delete _time | copy ts as _time | fields _time, _msg", apptest.LiveTailOpts{
		Offset: "0s",
	})
	defer ltr.Close()
	if ltr.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d; want %d", ltr.StatusCode, http.StatusOK)
	}
	if line, want := ltr.NextLine(t), fmt.Sprintf(`{"_time":%q,"_msg":"test"}`, ts); line != want {
		t.Fatalf("unexpected line\ngot\n%s\nwant\n%s", line, want)
	}
}
