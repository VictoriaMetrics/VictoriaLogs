package insertutil

import (
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

// rateLimitDelayMin is the minimum expected duration of a single rate limiting delay in tests.
//
// The delay lasts until the end of the current second, so tests exhaust the per-second budget just before measuring the delay.
// Tests with delays run in parallel, so every additional test doesn't increase the total duration of tests.
const rateLimitDelayMin = 500 * time.Millisecond

func TestIngestRateLimiterNil(t *testing.T) {
	if irl := newIngestRateLimiter(0, 0); irl != nil {
		t.Fatalf("expecting nil ingestRateLimiter for zero limits")
	}

	// The nil limiter never blocks.
	var irl *ingestRateLimiter
	startTime := time.Now()
	for range 10 {
		irl.register(1e9, 1e9)
	}
	if d := time.Since(startTime); d > 10*time.Second {
		t.Fatalf("nil ingestRateLimiter mustn't block; it took %s", d)
	}
}

func TestIngestRateLimiterRegister(t *testing.T) {
	f := func(name string, maxLogsPerSecond, maxBytesPerSecond int64, rows, bytes, maxRowsPerRegisterExpected, maxBytesPerRegisterExpected int) {
		t.Helper()

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			irl := newIngestRateLimiter(maxLogsPerSecond, maxBytesPerSecond)
			if irl.maxRowsPerRegister != maxRowsPerRegisterExpected || irl.maxBytesPerRegister != maxBytesPerRegisterExpected {
				t.Fatalf("unexpected limits per register; got (%d, %d); want (%d, %d)",
					irl.maxRowsPerRegister, irl.maxBytesPerRegister, maxRowsPerRegisterExpected, maxBytesPerRegisterExpected)
			}

			// The first per-second budget is available immediately.
			startTime := time.Now()
			irl.register(rows, bytes)
			if d := time.Since(startTime); d >= rateLimitDelayMin {
				t.Fatalf("unexpected delay while the limit isn't exceeded; it took %s", d)
			}

			// The budget is exhausted, so the next call must be delayed until the next second.
			startTime = time.Now()
			irl.register(1, 1)
			if d := time.Since(startTime); d < rateLimitDelayMin {
				t.Fatalf("too short delay for the exceeded limit: %s; want at least %s", d, rateLimitDelayMin)
			}
		})
	}

	f("logs", 1000, 0, 1000, 1e9, 1000, 0)
	f("bytes", 0, 1000, 1e9, 1000, 0, 1000)
}

func TestIngestRateLimiterStop(t *testing.T) {
	// Exceed the limit by an hour.
	irl := newIngestRateLimiter(1, 0)
	irl.register(3600, 0)

	// The stopped limiter must not delay callers, so graceful shutdown isn't delayed.
	close(irl.stopCh)
	startTime := time.Now()
	irl.register(1, 0)
	if d := time.Since(startTime); d > 10*time.Second {
		t.Fatalf("the stopped ingestRateLimiter mustn't block; it took %s", d)
	}
}

func TestLogMessageProcessorRateLimit(t *testing.T) {
	SetLogRowsStorage(BenchmarkStorage{})

	cp := &CommonParams{
		TimeFields: []string{"_time"},
	}
	fields := []logstorage.Field{
		{Name: "_msg", Value: "foo"},
	}
	rowLen := int64(logstorage.EstimatedJSONRowLen(fields))

	// newLMP returns the processor with its own rate limiter and without the periodic flusher,
	// so tests are independent and flushes are fully controlled by them.
	newLMP := func(maxLogsPerSecond, maxBytesPerSecond int64) *logMessageProcessor {
		lmp := cp.NewLogMessageProcessor("test", false).(*logMessageProcessor)
		lmp.irl = newIngestRateLimiter(maxLogsPerSecond, maxBytesPerSecond)
		return lmp
	}
	addRows := func(lmp *logMessageProcessor, rows int) time.Duration {
		startTime := time.Now()
		for range rows {
			lmp.AddRow(0, fields, -1)
		}
		return time.Since(startTime)
	}

	// f verifies that lmp with the given limits is flushed every rowsPerSecond rows and is delayed after that.
	f := func(name string, maxLogsPerSecond, maxBytesPerSecond int64, rowsPerSecond int) {
		t.Helper()

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lmp := newLMP(maxLogsPerSecond, maxBytesPerSecond)
			defer func() {
				// Stop the rate limiter in order to avoid the delay in lmp.MustClose().
				close(lmp.irl.stopCh)
				lmp.MustClose()
			}()

			// The logs aren't flushed until a second worth of the limit is added.
			addRows(lmp, rowsPerSecond-1)
			if lmp.unflushedRows != rowsPerSecond-1 {
				t.Fatalf("unexpected number of unflushed rows; got %d; want %d", lmp.unflushedRows, rowsPerSecond-1)
			}

			// The first flush consumes the available budget, so it isn't delayed.
			if d := addRows(lmp, 1); d >= rateLimitDelayMin {
				t.Fatalf("unexpected delay while the limit isn't exceeded; it took %s", d)
			}
			if lmp.unflushedRows != 0 {
				t.Fatalf("unexpected number of unflushed rows after reaching the limit; got %d; want 0", lmp.unflushedRows)
			}

			// The next second worth of logs must be delayed, since the budget is exhausted.
			if d := addRows(lmp, rowsPerSecond); d < rateLimitDelayMin {
				t.Fatalf("too short delay for the exceeded limit: %s; want at least %s", d, rateLimitDelayMin)
			}
			if lmp.unflushedRows != 0 {
				t.Fatalf("unexpected number of unflushed rows after the delay; got %d; want 0", lmp.unflushedRows)
			}
		})
	}

	f("logs", 1000, 0, 1000)
	f("bytes", 0, 10*rowLen, 10)
	f("logs-and-bytes", 1000, 10*rowLen, 10)

	t.Run("close", func(t *testing.T) {
		t.Parallel()

		// The remaining logs must be delayed on MustClose, so the limit isn't exceeded.
		lmp := newLMP(1000, 0)
		lmp.irl.register(1000, 0)
		addRows(lmp, 1)
		startTime := time.Now()
		lmp.MustClose()
		if d := time.Since(startTime); d < rateLimitDelayMin {
			t.Fatalf("too short delay on MustClose() for the exceeded limit: %s; want at least %s", d, rateLimitDelayMin)
		}
	})

	t.Run("unlimited", func(t *testing.T) {
		t.Parallel()

		// The processor without limits is neither flushed early nor delayed.
		lmp := newLMP(0, 0)
		startTime := time.Now()
		addRows(lmp, 3600)
		if lmp.unflushedRows != 3600 {
			t.Fatalf("unexpected number of unflushed rows; got %d; want 3600", lmp.unflushedRows)
		}
		lmp.MustClose()
		if d := time.Since(startTime); d > 10*time.Second {
			t.Fatalf("the processor without limits mustn't be delayed; it took %s", d)
		}
	})
}

func TestIngestRateLimiterStopBlockedCallers(t *testing.T) {
	irl := newIngestRateLimiter(1, 0)
	irl.register(3600, 0)

	const callers = 5
	doneCh := make(chan struct{}, callers)
	for range callers {
		go func() {
			irl.register(1, 0)
			doneCh <- struct{}{}
		}()
	}

	select {
	case <-doneCh:
		t.Fatalf("the caller mustn't be unblocked before the ingestRateLimiter is stopped")
	case <-time.After(100 * time.Millisecond):
	}

	close(irl.stopCh)
	timeoutCh := time.After(10 * time.Second)
	for i := range callers {
		select {
		case <-doneCh:
		case <-timeoutCh:
			t.Fatalf("only %d out of %d blocked callers were unblocked after stopping the ingestRateLimiter", i, callers)
		}
	}
}
