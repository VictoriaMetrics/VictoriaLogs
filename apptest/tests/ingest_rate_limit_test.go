package tests

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

// TestVlsingleIngestRateLimitHTTP verifies that HTTP data ingestion requests are throttled instead of being rejected
// when the limits set via -insert.maxLogsPerSecond or -insert.maxBytesPerSecond are exceeded.
func TestVlsingleIngestRateLimitHTTP(t *testing.T) {
	f := func(t *testing.T, flag string) {
		t.Helper()

		tc := apptest.NewTestCase(t)
		defer tc.Stop()

		sut := tc.MustStartVlsingle("vlsingle", []string{flag})
		ingestURL := fmt.Sprintf("http://%s/insert/loki/api/v1/push", sut.HTTPAddr())

		post := func(logsCount int, msg string) time.Duration {
			t.Helper()

			values := make([]string, logsCount)
			for i := range values {
				values[i] = fmt.Sprintf(`["%d",%q]`, time.Now().UnixNano(), msg)
			}
			data := fmt.Sprintf(`{"streams":[{"stream":{"app":"test"},"values":[%s]}]}`, strings.Join(values, ","))
			startTime := time.Now()
			resp, err := http.Post(ingestURL, "application/json", bytes.NewBufferString(data))
			if err != nil {
				t.Fatalf("cannot send request to %s: %s", ingestURL, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode/100 != 2 {
				t.Fatalf("unexpected status code; got %d; want 2xx", resp.StatusCode)
			}
			return time.Since(startTime)
		}

		if d := post(300, "first"); d < 1500*time.Millisecond {
			t.Fatalf("the request above the limit must be throttled for at least 1.5s; it took %s", d)
		}

		post(1, "second")

		sut.ForceFlush(t)
		got := sut.LogsQLQuery(t, "* | stats by (_msg) count() rows | sort by (_msg)", apptest.QueryOpts{})
		assertLogsQLResponseEqual(t, got, &apptest.LogsQLQueryResponse{
			LogLines: []string{
				`{"_msg":"first","rows":"300"}`,
				`{"_msg":"second","rows":"1"}`,
			},
		})
	}

	t.Run("maxLogsPerSecond", func(t *testing.T) {
		f(t, "-insert.maxLogsPerSecond=100")
	})
	t.Run("maxBytesPerSecond", func(t *testing.T) {
		f(t, "-insert.maxBytesPerSecond=3000")
	})
}

// TestVlsingleIngestRateLimitStream verifies that streams of logs are throttled in the middle
// when the limit set via -insert.maxLogsPerSecond is exceeded.
func TestVlsingleIngestRateLimitStream(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()

	sut := tc.MustStartVlsingle("vlsingle", []string{"-insert.maxLogsPerSecond=100"})

	lines := make([]string, 350)
	for i := range lines {
		lines[i] = fmt.Sprintf(`{"_msg":"throttled","i":"%d"}`, i)
	}

	startTime := time.Now()
	sut.JSONLineWrite(t, lines, apptest.IngestOpts{})
	if d := time.Since(startTime); d < 1500*time.Millisecond {
		t.Fatalf("the stream must be throttled for at least 1.5s; it took %s", d)
	}

	sut.ForceFlush(t)
	got := sut.LogsQLQuery(t, "* | stats count() rows", apptest.QueryOpts{})
	assertLogsQLResponseEqual(t, got, &apptest.LogsQLQueryResponse{
		LogLines: []string{
			`{"rows":"350"}`,
		},
	})
}
