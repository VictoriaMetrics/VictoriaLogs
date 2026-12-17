package insertutil

import (
	"fmt"
	"math"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/ratelimiter"
	"github.com/VictoriaMetrics/metrics"
)

// globalRateLimiter is nil if both -insert.maxLogsPerSecond and -insert.maxBytesPerSecond aren't set.
var globalRateLimiter *ingestRateLimiter

var (
	_ = metrics.NewGauge(`vl_insert_rate_limit{limit="logs"}`, func() float64 { return float64(*maxLogsPerSecond) })
	_ = metrics.NewGauge(`vl_insert_rate_limit{limit="bytes"}`, func() float64 { return float64(maxBytesPerSecond.N) })
)

// InitRateLimiter initializes the data ingestion rate limiter from -insert.maxLogsPerSecond and -insert.maxBytesPerSecond.
// It must be called before starting data ingestion.
func InitRateLimiter() {
	globalRateLimiter = newIngestRateLimiter(*maxLogsPerSecond, maxBytesPerSecond.N)
	if globalRateLimiter != nil {
		logger.Infof("limiting data ingestion rate with -insert.maxLogsPerSecond=%d and -insert.maxBytesPerSecond=%d; zero value means no limit", *maxLogsPerSecond, maxBytesPerSecond.N)
	}
}

// StopRateLimiter unblocks the data ingestion throttled by the rate limiter.
// It must be called before stopping the servers accepting the ingested data, so the throttled connections
// do not delay graceful shutdown. Nobody is throttled after the call.
func StopRateLimiter() {
	if globalRateLimiter != nil {
		close(globalRateLimiter.stopCh)
	}
}

// ingestRateLimiter applies -insert.maxLogsPerSecond and -insert.maxBytesPerSecond limits.
// The data ingestion is throttled when any of the limits is exceeded.
// The limiter itself neither rejects nor drops the data. Note that throttled HTTP requests hold
// -maxConcurrentInserts slots while waiting, so new requests may be rejected
// by the concurrency limiter if all the slots are occupied for longer than -insert.maxQueueDuration.
// The nil ingestRateLimiter is valid. It applies no limits.
type ingestRateLimiter struct {
	logs  *ratelimiter.RateLimiter
	bytes *ratelimiter.RateLimiter

	maxRowsPerRegister  int
	maxBytesPerRegister int

	stopCh chan struct{}
}

func newIngestRateLimiter(maxLogsPerSecond, maxBytesPerSecond int64) *ingestRateLimiter {
	if maxLogsPerSecond <= 0 && maxBytesPerSecond <= 0 {
		return nil
	}

	irl := &ingestRateLimiter{
		stopCh: make(chan struct{}),
	}
	if maxLogsPerSecond > 0 {
		irl.logs = ratelimiter.New(maxLogsPerSecond, getRateLimitReachedCounter("logs"), irl.stopCh)
		irl.maxRowsPerRegister = int(min(maxLogsPerSecond, math.MaxInt32))
	}
	if maxBytesPerSecond > 0 {
		irl.bytes = ratelimiter.New(maxBytesPerSecond, getRateLimitReachedCounter("bytes"), irl.stopCh)
		irl.maxBytesPerRegister = int(min(maxBytesPerSecond, math.MaxInt32))
	}
	return irl
}

func getRateLimitReachedCounter(limitName string) *metrics.Counter {
	return metrics.GetOrCreateCounter(fmt.Sprintf(`vl_insert_rate_limit_reached_total{limit=%q}`, limitName))
}

// register registers the given number of rows and bytes to ingest.
// It blocks if the data ingestion rate exceeds the limits. It is unblocked when irl is stopped.
// The limits are checked sequentially, so the delays are summed when both limits are exceeded.
func (irl *ingestRateLimiter) register(rows, bytes int) {
	if irl == nil {
		return
	}
	irl.logs.Register(rows)
	irl.bytes.Register(bytes)
}
