package logstorage

import (
	"container/heap"
	"math"
	"sync"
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

	// n is the number of the best rows needed by the pipe: offset+limit.
	n int

	// mu protects best.
	mu sync.Mutex

	// best contains up to n best _time values seen by the pipe.
	best timeSortedNHeap
}

func newTimeSortedNThreshold(isDesc bool, n uint64) *timeSortedNThreshold {
	tsnt := &timeSortedNThreshold{
		isDesc: isDesc,
		n:      int(min(n, math.MaxInt)),
		best: timeSortedNHeap{
			isDesc: isDesc,
		},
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

// isWorseTimestamp returns true if the given timestamp seen in pipes is worse than the current threshold.
func (tsnt *timeSortedNThreshold) isWorseTimestamp(timestamp int64) bool {
	if tsnt == nil {
		return false
	}
	return isWorseInt64(timestamp, tsnt.threshold.Load(), tsnt.isDesc)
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

// update registers the _time values of the rows kept by the pipe and moves the threshold accordingly.
func (tsnt *timeSortedNThreshold) update(timestamps []int64) {
	if tsnt == nil || len(timestamps) == 0 {
		return
	}

	tsnt.mu.Lock()
	h := &tsnt.best
	for _, ts := range timestamps {
		if h.Len() < tsnt.n {
			heap.Push(h, ts)
		} else if isWorseInt64(h.a[0], ts, tsnt.isDesc) {
			h.a[0] = ts
			heap.Fix(h, 0)
		}
	}
	var threshold int64
	full := h.Len() == tsnt.n
	if full {
		threshold = h.a[0]
	}
	tsnt.mu.Unlock()

	if full {
		tsnt.updateThreshold(threshold)
	}
}

// timeSortedNHeap is a heap of _time values with the worst value at a[0].
type timeSortedNHeap struct {
	// isDesc is set if the biggest _time values are the best.
	isDesc bool

	a []int64
}

func (h *timeSortedNHeap) Len() int {
	return len(h.a)
}

func (h *timeSortedNHeap) Swap(i, j int) {
	a := h.a
	a[i], a[j] = a[j], a[i]
}

func (h *timeSortedNHeap) Less(i, j int) bool {
	a := h.a

	// The worst value must be at a[0].
	return isWorseInt64(a[i], a[j], h.isDesc)
}

func (h *timeSortedNHeap) Push(x any) {
	h.a = append(h.a, x.(int64))
}

func (h *timeSortedNHeap) Pop() any {
	a := h.a
	x := a[len(a)-1]
	h.a = a[:len(a)-1]
	return x
}

func isWorseInt64(a, b int64, isDesc bool) bool {
	if isDesc {
		return a < b
	}
	return a > b
}
