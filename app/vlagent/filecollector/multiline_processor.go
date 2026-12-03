package filecollector

import (
	"bytes"
	"math"
	"regexp"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/metrics"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlagent/tail"
)

// multilineConfig contains settings for joining multi-line log entries.
type multilineConfig struct {
	// startRe matches the first line of a log entry.
	startRe *regexp.Regexp

	// maxLines is the maximum number of lines in a single log entry.
	maxLines int

	// maxBytes is the maximum size of a single log entry.
	maxBytes int

	// timeout is the duration without new lines in the file, after which the pending log entry is sent.
	timeout time.Duration
}

var parsedMultilineConfigs []*multilineConfig

// getMultilineConfig returns multi-line settings for the -fileCollector.glob at argIdx position.
//
// It returns nil if multi-line log entries must not be joined.
func getMultilineConfig(argIdx int) *multilineConfig {
	if argIdx >= len(parsedMultilineConfigs) {
		return nil
	}
	return parsedMultilineConfigs[argIdx]
}

func initMultilineConfigs() {
	if len(*multilineStartRegexp) > len(*glob) {
		logger.Fatalf("the number of -fileCollector.multilineStartRegexp values (%d) exceeds the number of -fileCollector.glob values (%d); "+
			"note that a comma outside quotes and braces separates values, so use [,] for matching a comma in the regexp",
			len(*multilineStartRegexp), len(*glob))
	}

	parsedMultilineConfigs = make([]*multilineConfig, 0, len(*glob))
	for i, g := range *glob {
		s := multilineStartRegexp.GetOptionalArg(i)
		if s == "" {
			parsedMultilineConfigs = append(parsedMultilineConfigs, nil)
			continue
		}

		re, err := regexp.Compile(s)
		if err != nil {
			logger.Fatalf("cannot parse -fileCollector.multilineStartRegexp=%q for -fileCollector.glob=%q: %s", s, g, err)
		}
		maxLines := multilineMaxLines.GetOptionalArg(i)
		if maxLines <= 0 {
			logger.Fatalf("-fileCollector.multilineMaxLines for -fileCollector.glob=%q must be positive; got %d", g, maxLines)
		}
		maxBytes := multilineMaxBytes.GetOptionalArg(i)
		if maxBytes <= 0 {
			logger.Fatalf("-fileCollector.multilineMaxBytes for -fileCollector.glob=%q must be positive; got %d", g, maxBytes)
		}
		timeout := multilineTimeout.GetOptionalArg(i)
		if timeout < 0 {
			logger.Fatalf("-fileCollector.multilineTimeout for -fileCollector.glob=%q cannot be negative; got %s", g, timeout)
		}

		parsedMultilineConfigs = append(parsedMultilineConfigs, &multilineConfig{
			startRe:  re,
			maxLines: maxLines,
			// Cap the limit, since int is 32-bit on 32-bit platforms.
			maxBytes: int(min(maxBytes, math.MaxInt)),
			timeout:  timeout,
		})
	}
}

// multilineProcessor joins multi-line log entries such as stack traces into a single log entry.
//
// A log entry starts at the line matching multilineConfig.startRe and includes all the following lines,
// which do not match it. The lines are joined with '\n'. The log entry is sent to the storage when the next log entry starts,
// when the file has no new lines for multilineConfig.timeout, when the file is rotated or deleted (see tail.Processor.Flush),
// or when the entry exceeds multilineConfig limits.
//
// The pending log entry isn't committed to the checkpointsDB, so it is read again from its first line after vlagent restart.
type multilineProcessor struct {
	p        *processor
	mc       *multilineConfig
	filePath string

	// buf contains the pending log entry.
	buf []byte

	// lines is the number of lines in buf. Zero means there is no pending log entry.
	lines int

	// idleStart is the time of the first Flush call after the last TryAddLine call.
	// It is zero if there were no Flush calls since then.
	idleStart time.Time
}

func newMultilineProcessor(p *processor, mc *multilineConfig, filePath string) *multilineProcessor {
	return &multilineProcessor{
		p:        p,
		mc:       mc,
		filePath: filePath,
	}
}

func (mp *multilineProcessor) TryAddLine(line []byte) tail.Commit {
	mp.idleStart = time.Time{}

	if mp.lines > 0 && !mp.mc.startRe.Match(line) {
		if mp.lines < mp.mc.maxLines && len(mp.buf)+len("\n")+len(line) <= mp.mc.maxBytes {
			mp.buf = append(mp.buf, '\n')
			mp.buf = append(mp.buf, line...)
			mp.lines++
			return tail.CommitNone
		}

		multilineEntriesSplitTotal.Inc()
		multilineEntrySplitLogger.Warnf("splitting multi-line log entry from file %q, since it exceeds -fileCollector.multilineMaxLines=%d "+
			"or -fileCollector.multilineMaxBytes=%d; make sure -fileCollector.multilineStartRegexp=%q matches the first line of every log entry",
			mp.filePath, mp.mc.maxLines, mp.mc.maxBytes, mp.mc.startRe)
	}

	// The line starts a new log entry, so the pending log entry is complete.
	mp.flushPending()

	if len(line) == 0 {
		// Do not start log entries with empty lines.
		return tail.CommitLine
	}

	mp.buf = append(mp.buf[:0], line...)
	mp.lines = 1
	return tail.CommitBeforeLine
}

var (
	multilineEntriesSplitTotal = metrics.GetOrCreateCounter(`vl_multiline_entries_split_total{type="file_logs"}`)
	multilineEntrySplitLogger  = logger.WithThrottler("multiline_entry_split", 5*time.Second)
)

// flushPending sends the pending log entry to the storage.
func (mp *multilineProcessor) flushPending() {
	if mp.lines == 0 {
		return
	}

	// Trailing empty lines usually separate log entries, so they aren't a part of the log entry.
	entry := bytes.TrimRight(mp.buf, "\r\n")
	mp.p.addLine(entry)

	mp.buf = mp.buf[:0]
	mp.lines = 0
}

func (mp *multilineProcessor) Flush(force bool) bool {
	if mp.lines > 0 && !force && !mp.isIdle() {
		// The next lines of the pending log entry may be written soon, so keep it.
		mp.p.Flush(false)
		return false
	}

	mp.flushPending()
	return mp.p.Flush(force)
}

// isIdle returns true if the file has no new lines for multilineConfig.timeout.
//
// The idle time is counted from the first Flush call after the last line, since Flush is called when the file has no new lines.
func (mp *multilineProcessor) isIdle() bool {
	if mp.idleStart.IsZero() {
		mp.idleStart = time.Now()
	}
	return time.Since(mp.idleStart) >= mp.mc.timeout
}

// MustClose drops the pending log entry, since it isn't committed to the checkpointsDB,
// so it is read again from its first line after vlagent restart.
func (mp *multilineProcessor) MustClose() {
	mp.buf = nil
	mp.lines = 0
	mp.p.MustClose()
}
