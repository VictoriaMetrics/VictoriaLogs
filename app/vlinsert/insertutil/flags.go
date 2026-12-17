package insertutil

import (
	"flag"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/flagutil"
)

var (
	// MaxLineSizeBytes is the maximum length of a single line for /insert/* handlers
	MaxLineSizeBytes = flagutil.NewBytes("insert.maxLineSizeBytes", 256*1024, "The maximum size of a single line, including the trailing newline, that can be read by /insert/* handlers. Regardless of this flag, entries above the 2 MB limit are ignored, "+
		"see https://docs.victoriametrics.com/victorialogs/faq/#what-length-a-log-record-is-expected-to-have")

	// MaxFieldsPerLine is the maximum number of fields per line for /insert/* handlers
	MaxFieldsPerLine = flag.Int("insert.maxFieldsPerLine", 1000, "The maximum number of log fields per line, which can be read by /insert/* handlers; "+
		"see https://docs.victoriametrics.com/victorialogs/faq/#how-many-fields-a-single-log-entry-may-contain")

	// DefaultMsgValue is the default value for _msg field if the ingested log entry doesn't contain it.
	DefaultMsgValue = flag.String("defaultMsgValue", "missing _msg field; see https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field",
		"Default value for _msg field if the ingested log entry doesn't contain it; see https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field")

	maxLogsPerSecond = flag.Int64("insert.maxLogsPerSecond", 0, "The maximum number of logs, which can be ingested per second across all the data ingestion protocols. "+
		"Data ingestion is throttled when the limit is exceeded. Zero value disables the limit. "+
		"See https://docs.victoriametrics.com/victorialogs/data-ingestion/#rate-limiting . See also -insert.maxBytesPerSecond")

	maxBytesPerSecond = flagutil.NewBytes("insert.maxBytesPerSecond", 0, "The maximum size of logs, which can be ingested per second across all the data ingestion protocols. "+
		"Data ingestion is throttled when the limit is exceeded. Zero value disables the limit. "+
		"See https://docs.victoriametrics.com/victorialogs/data-ingestion/#rate-limiting . See also -insert.maxLogsPerSecond")
)
