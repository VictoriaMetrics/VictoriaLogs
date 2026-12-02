package logstorage

import (
	"container/heap"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// initTimeSortedNThreshold attaches a new threshold to the `sort`, `first` or `last` pipe, which orders rows by _time and has a limit.
// It returns the updated pipes and the threshold.
//
// The threshold is attached only if the pipes in front of such a pipe process every row independently of other rows and keep _time values
// or shift them by a fixed offset (`time_add`), so these values can be compared to the _time values in the storage.
//
// timeOffset is subtracted from the _time values read from the storage before passing them to pipes.
//
// pipes and nil are returned if the threshold cannot be attached.
func initTimeSortedNThreshold(pipes []pipe, timeOffset int64) ([]pipe, *timeSortedNThreshold) {
	for i, p := range pipes {
		if p.canReturnTimeSortedNResults() {
			if pa, ok := p.(*pipeTimeAdd); ok && pa.field == "_time" {
				// The pipe subtracts pa.offset from _time values in the same way as timeOffset is subtracted,
				// so add pa.offset to timeOffset.
				timeOffset = SubInt64NoOverflow(timeOffset, -pa.offset)
			}
			continue
		}

		var ps *pipeSort
		switch t := p.(type) {
		case *pipeSort:
			ps = t
		case *pipeFirst:
			ps = t.ps
		case *pipeLast:
			ps = t.ps
		default:
			return pipes, nil
		}
		if ps.limit == 0 || len(ps.partitionByFields) > 0 || len(ps.byFields) != 1 || ps.byFields[0].name != "_time" {
			return pipes, nil
		}

		t := newTimeSortedNThreshold(ps.offset+ps.limit, ps.byFields[0].isDesc != ps.isDesc, timeOffset)
		pipesNew := slices.Clone(pipes)
		pipesNew[i] = withTimeSortedNThreshold(p, t)
		return pipesNew, t
	}
	return pipes, nil
}

// withTimeSortedNThreshold returns a copy of the `sort`, `first` or `last` pipe p with the threshold t attached.
func withTimeSortedNThreshold(p pipe, t *timeSortedNThreshold) pipe {
	switch pt := p.(type) {
	case *pipeSort:
		ps := *pt
		ps.timeSortedNThreshold = t
		return &ps
	case *pipeFirst:
		ps := *pt.ps
		ps.timeSortedNThreshold = t
		return &pipeFirst{ps: &ps}
	case *pipeLast:
		ps := *pt.ps
		ps.timeSortedNThreshold = t
		return &pipeLast{ps: &ps}
	default:
		logger.Panicf("BUG: unexpected pipe %T", p)
		return nil
	}
}

// timeSortedNThreshold tracks the _time value of the n-th best row seen by the `sort`, `first` or `last` pipe, which orders rows by _time.
//
// Rows and blocks with worse _time values can be skipped, since the pipe cannot return them.
type timeSortedNThreshold struct {
	// isDesc is set if the biggest _time values are the best.
	isDesc bool

	// n is the number of the best rows needed by the pipe: offset+limit.
	n int

	// timeOffset is subtracted from the _time values read from the storage before passing them to pipes.
	timeOffset int64

	// value is the current threshold. It only moves towards better _time values.
	//
	// It is updated under mu together with best, since update is called by workers in parallel.
	// It is read without mu, so block skipping doesn't wait for update. This is why it is atomic.
	// A stale value is safe, since it is worse than the current one, so fewer blocks are skipped.
	value atomic.Int64

	// mu protects best.
	mu sync.Mutex

	// best contains up to n best _time values seen by the pipe.
	best timeSortedNHeap
}

func newTimeSortedNThreshold(n uint64, isDesc bool, timeOffset int64) *timeSortedNThreshold {
	t := &timeSortedNThreshold{
		isDesc:     isDesc,
		n:          int(min(n, math.MaxInt)),
		timeOffset: timeOffset,
		best: timeSortedNHeap{
			isDesc: isDesc,
		},
	}
	if t.isDesc {
		t.value.Store(math.MinInt64)
	} else {
		t.value.Store(math.MaxInt64)
	}
	return t
}

// load returns the current threshold.
func (t *timeSortedNThreshold) load() int64 {
	return t.value.Load()
}

// isWorse returns true if the _time value a is worse than the _time value b.
func (t *timeSortedNThreshold) isWorse(a, b int64) bool {
	if t.isDesc {
		return a < b
	}
	return a > b
}

// canSkipTimeRange returns true if all the rows on the [minTimestamp, maxTimestamp] time range in the storage are worse than the threshold.
//
// false is returned if t is nil.
func (t *timeSortedNThreshold) canSkipTimeRange(minTimestamp, maxTimestamp int64) bool {
	if t == nil {
		return false
	}
	ts := minTimestamp
	if t.isDesc {
		ts = maxTimestamp
	}
	ts = SubInt64NoOverflow(ts, t.timeOffset)
	return t.isWorse(ts, t.load())
}

// update registers the _time values of the rows kept by the pipe and moves the threshold accordingly.
func (t *timeSortedNThreshold) update(timestamps []int64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	h := &t.best
	for _, ts := range timestamps {
		if h.Len() < t.n {
			heap.Push(h, ts)
		} else if t.isWorse(h.a[0], ts) {
			h.a[0] = ts
			heap.Fix(h, 0)
		}
	}
	if h.Len() == t.n {
		t.value.Store(h.a[0])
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
	if h.isDesc {
		return a[i] < a[j]
	}
	return a[i] > a[j]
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

// searchPartitionsTimeSortedN searches ptws starting from the partition with the best _time values.
//
// ptws must be sorted by day in ascending order.
//
// Partitions are searched one by one, so the partitions with worse rows can be skipped after the threshold moves.
func searchPartitionsTimeSortedN(ptws []*partitionWrapper, sso *storageSearchOptions, qs *QueryStats, workCh chan<- *blockSearchWorkBatch, stopCh <-chan struct{}) []partitionSearchFinalizer {
	t := sso.timeSortedNThreshold
	qsLocal := &QueryStats{}
	psfs := make([]partitionSearchFinalizer, 0, len(ptws))
	for i := range ptws {
		if needStop(stopCh) {
			break
		}

		ptw := ptws[i]
		if t.isDesc {
			ptw = ptws[len(ptws)-1-i]
		}
		minTimestamp := ptw.day * nsecsPerDay
		maxTimestamp := minTimestamp + nsecsPerDay - 1
		if t.canSkipTimeRange(minTimestamp, maxTimestamp) {
			// The remaining partitions contain only worse rows.
			break
		}

		partitionSearchConcurrencyLimitCh <- struct{}{}
		psfs = append(psfs, ptw.pt.search(sso, qsLocal, workCh, stopCh))
		<-partitionSearchConcurrencyLimitCh
	}
	qs.UpdateAtomic(qsLocal)
	return psfs
}

// searchPartsTimeSortedN searches pws starting from the part with the best _time values.
func searchPartsTimeSortedN(pws []*partWrapper, pso *partitionSearchOptions, qs *QueryStats, workCh chan<- *blockSearchWorkBatch, stopCh <-chan struct{}) {
	t := pso.timeSortedNThreshold
	if t.isDesc {
		sort.Slice(pws, func(i, j int) bool {
			return pws[i].p.ph.MaxTimestamp > pws[j].p.ph.MaxTimestamp
		})
	} else {
		sort.Slice(pws, func(i, j int) bool {
			return pws[i].p.ph.MinTimestamp < pws[j].p.ph.MinTimestamp
		})
	}

	bhss := getBlockHeaders()
	defer putBlockHeaders(bhss)

	for _, pw := range pws {
		if needStop(stopCh) {
			return
		}
		ph := &pw.p.ph
		if t.canSkipTimeRange(ph.MinTimestamp, ph.MaxTimestamp) {
			// The remaining parts contain only worse rows, since pws are sorted by their best _time values.
			return
		}
		pw.p.searchTimeSortedN(pso, qs, bhss, workCh, stopCh)
	}
}

// searchTimeSortedN searches the part p for blocks matching pso.
//
// Blocks of every stream are ordered by time in the part. They are visited from the end if the biggest _time values are the best,
// so the threshold can skip the worse blocks of every stream.
func (p *part) searchTimeSortedN(pso *partitionSearchOptions, qs *QueryStats, bhss *blockHeaders, workCh chan<- *blockSearchWorkBatch, stopCh <-chan struct{}) {
	t := pso.timeSortedNThreshold

	ibhs := p.indexBlockHeaders
	for i := range ibhs {
		if needStop(stopCh) {
			return
		}

		idx := i
		if t.isDesc {
			idx = len(ibhs) - 1 - i
		}
		ibh := &ibhs[idx]
		if !pso.matchTimeRange(ibh.minTimestamp, ibh.maxTimestamp) || t.canSkipTimeRange(ibh.minTimestamp, ibh.maxTimestamp) {
			continue
		}

		// The index block contains blocks for streams starting from ibh.streamID and ending with the first stream of the next index block.
		var maxStreamID *streamID
		if idx+1 < len(ibhs) {
			maxStreamID = &ibhs[idx+1].streamID
		}
		if !pso.hasStreamIDsInRange(&ibh.streamID, maxStreamID) {
			continue
		}

		bhss.bhs = ibh.mustReadBlockHeaders(bhss.bhs[:0], p, qs)
		bhs := bhss.bhs
		for j := range bhs {
			bh := &bhs[j]
			if t.isDesc {
				bh = &bhs[len(bhs)-1-j]
			}
			th := &bh.timestampsHeader
			if !pso.matchTimeRange(th.minTimestamp, th.maxTimestamp) || t.canSkipTimeRange(th.minTimestamp, th.maxTimestamp) {
				continue
			}
			if !pso.hasStreamIDsInRange(&bh.streamID, &bh.streamID) {
				continue
			}

			// Schedule every block in a separate batch, so the blocks scheduled first are processed by all the workers in parallel.
			bswb := getBlockSearchWorkBatch()
			bswb.appendBlockSearchWork(p, pso, bh)
			select {
			case <-stopCh:
				putBlockSearchWorkBatch(bswb)
				return
			case workCh <- bswb:
			}
		}
	}
}

// hasStreamIDsInRange returns true if pso selects at least a single stream in the [minStreamID, maxStreamID] range.
//
// maxStreamID may be nil if the range has no upper bound.
func (pso *partitionSearchOptions) hasStreamIDsInRange(minStreamID, maxStreamID *streamID) bool {
	if len(pso.tenantIDs) > 0 {
		tenantIDs := pso.tenantIDs
		n := sort.Search(len(tenantIDs), func(i int) bool {
			return !tenantIDs[i].less(&minStreamID.tenantID)
		})
		return n < len(tenantIDs) && (maxStreamID == nil || !maxStreamID.tenantID.less(&tenantIDs[n]))
	}

	streamIDs := pso.streamIDs
	n := sort.Search(len(streamIDs), func(i int) bool {
		return !streamIDs[i].less(minStreamID)
	})
	return n < len(streamIDs) && (maxStreamID == nil || !maxStreamID.less(&streamIDs[n]))
}
