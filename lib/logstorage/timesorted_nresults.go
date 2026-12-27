package logstorage

import (
	"math"
	"sync/atomic"
)

// timeSortedNThreshold tracks the _time value of the n-th best row seen by the `sort`, `first` or `last` pipe, which orders rows by _time.
//
// Rows with worse _time values can be skipped, since the pipe cannot return them.
type timeSortedNThreshold struct {
	// isDesc is set if the biggest _time values are the best, otherwise the smallest _time values are the best.
	isDesc bool

	// threshold is the current timestamp threshold seen in pipes. It only moves towards better _time values.
	//
	// It is updated by parallel pipe workers via updateThreshold() calls.
	threshold atomic.Int64
}

func newTimeSortedNThreshold(isDesc bool) *timeSortedNThreshold {
	tsnt := &timeSortedNThreshold{
		isDesc: isDesc,
	}

	threshold := int64(math.MaxInt64)
	if isDesc {
		threshold = math.MinInt64
	}
	tsnt.threshold.Store(threshold)

	return tsnt
}

// getAdjustedTimeRange returns the updated [minTimestamp, maxTimestamp] time range according to the current threshold.
//
// the timeOffset is subtracted from the threshold before adjusting the time range.
func (tsnt *timeSortedNThreshold) getAdjustedTimeRange(minTimestamp, maxTimestamp, timeOffset int64) (int64, int64) {
	if tsnt == nil {
		return minTimestamp, maxTimestamp
	}

	threshold := tsnt.threshold.Load()
	threshold = SubInt64NoOverflow(threshold, timeOffset)

	if tsnt.isDesc {
		minTimestamp = max(minTimestamp, threshold)
	} else {
		maxTimestamp = min(maxTimestamp, threshold)
	}
	return minTimestamp, maxTimestamp
}

// updateThreshold updates tsnt.threshold with the given timestamp seen in pipes if it is better than the current threshold.
func (tsnt *timeSortedNThreshold) updateThreshold(timestamp int64) {
	if tsnt == nil {
		return
	}

	for {
		threshold := tsnt.threshold.Load()
		if !isWorseInt64(threshold, timestamp, tsnt.isDesc) {
			return
		}
		if tsnt.threshold.CompareAndSwap(threshold, timestamp) {
			return
		}
	}
}

func isWorseInt64(a, b int64, isDesc bool) bool {
	if isDesc {
		return a < b
	}
	return a > b
}
