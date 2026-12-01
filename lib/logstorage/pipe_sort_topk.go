package logstorage

import (
	"container/heap"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"unsafe"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/atomicutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/slicesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/stringsutil"
)

func newPipeTopkProcessor(ps *pipeSort, stopCh <-chan struct{}, cancel func(), ppNext pipeProcessor) pipeProcessor {
	ptp := &pipeTopkProcessor{
		ps:     ps,
		stopCh: stopCh,
		cancel: cancel,
		ppNext: ppNext,
	}
	ptp.shards.Init = func(shard *pipeTopkProcessorShard) {
		shard.ps = ps
	}

	return ptp
}

type pipeTopkProcessor struct {
	ps     *pipeSort
	stopCh <-chan struct{}
	cancel func()
	ppNext pipeProcessor

	shards atomicutil.Slice[pipeTopkProcessorShard]

	mem queryMemoryReservation
}

type pipeTopkProcessorShard struct {
	// ps points to the parent pipeSort.
	ps *pipeSort

	// partitionColumns contains 'partition by' columns
	partitionColumns []*blockResultColumn

	// rowsByPartition contains per-partition rows
	rowsByPartition map[string]*pipeTopkRows

	// partitionKey is a temporary buffer for constructing partition key
	partitionKey []byte

	// tmpRow is used as a temporary row when determining whether the next ingested row must be stored in the shard.
	tmpRow pipeTopkRow

	// these are aux fields for determining whether the next row must be stored in rows.
	byColumnValues  [][]string
	csOther         []*blockResultColumn
	byColumns       []string
	byColumnsIsTime []bool
	otherValues     []string

	// otherNames contains the names of csOther.
	// Rows (pipeTopkRow) added to the heap usually come from blocks with the same columns,
	// so they share this slice instead of copying the names for every row.
	//
	// It is reset to nil when a block comes with other columns.
	// It is allocated when the next row is added to the heap,
	// so blocks without added rows don't allocate it.
	otherNames []string

	// keptTimestamps is a temporary buffer for the _time values of the rows kept from the current block.
	keptTimestamps []int64

	// parsedTimestamps is a temporary buffer for the _time values parsed from a string _time column.
	parsedTimestamps []int64

	// stateSizeBudget is the remaining budget for the whole state size for the shard.
	// The per-shard budget is provided in chunks from the parent pipeTopkProcessor.
	stateSizeBudget int
}

type pipeTopkRows struct {
	// ps points to the parent pipeSort.
	ps *pipeSort

	// rows contains rows tracked by the given shard.
	rows []*pipeTopkRow

	// rowNext points to the next index at rows during merge shards phase
	rowNext int
}

func (rs *pipeTopkRows) Len() int {
	return len(rs.rows)
}

func (rs *pipeTopkRows) Swap(i, j int) {
	rows := rs.rows
	rows[i], rows[j] = rows[j], rows[i]
}

func (rs *pipeTopkRows) Less(i, j int) bool {
	rows := rs.rows

	// This is max heap
	return topkLess(rs.ps, rows[j], rows[i])
}

func (rs *pipeTopkRows) Push(x any) {
	r := x.(*pipeTopkRow)
	rs.rows = append(rs.rows, r)
}

func (rs *pipeTopkRows) Pop() any {
	rows := rs.rows
	x := rows[len(rows)-1]
	rows[len(rows)-1] = nil
	rs.rows = rows[:len(rows)-1]
	return x
}

type pipeTopkRow struct {
	byColumns       []string
	byColumnsIsTime []bool

	// otherNames contains the names for otherValues. It is shared among rows with the same set of columns,
	// so the names aren't copied per row.
	otherNames  []string
	otherValues []string

	timestamp int64
}

func (r *pipeTopkRow) init(byColumns []string, byColumnsIsTime []bool, timestamp int64) {
	r.byColumns = byColumns
	r.byColumnsIsTime = byColumnsIsTime
	r.otherNames = nil
	r.otherValues = nil
	r.timestamp = timestamp
}

func (r *pipeTopkRow) clone() *pipeTopkRow {
	// Copy all the strings into a single buffer, so the number of memory allocations doesn't depend on the number of columns.
	n := 0
	for _, v := range r.byColumns {
		n += len(v)
	}
	for _, v := range r.otherValues {
		n += len(v)
	}
	var a arena
	a.preallocate(n)

	byColumnsCopy := make([]string, len(r.byColumns))
	for i := range byColumnsCopy {
		byColumnsCopy[i] = a.copyString(r.byColumns[i])
	}

	byColumnsIsTime := append([]bool{}, r.byColumnsIsTime...)

	otherValuesCopy := make([]string, len(r.otherValues))
	for i := range otherValuesCopy {
		otherValuesCopy[i] = a.copyString(r.otherValues[i])
	}

	return &pipeTopkRow{
		byColumns:       byColumnsCopy,
		byColumnsIsTime: byColumnsIsTime,
		otherNames:      r.otherNames,
		otherValues:     otherValuesCopy,
		timestamp:       r.timestamp,
	}
}

func (r *pipeTopkRow) sizeBytes() int {
	n := int(unsafe.Sizeof(*r))

	for _, v := range r.byColumns {
		n += len(v)
	}
	n += len(r.byColumns) * int(unsafe.Sizeof(r.byColumns[0]))

	n += len(r.byColumnsIsTime) * int(unsafe.Sizeof(r.byColumnsIsTime[0]))

	for _, v := range r.otherValues {
		n += len(v)
	}
	n += len(r.otherValues) * int(unsafe.Sizeof(r.otherValues[0]))

	// otherNames is shared among rows, but it is counted for every row, so its size is released when the row is dropped.
	for _, name := range r.otherNames {
		n += len(name)
	}
	n += len(r.otherNames) * int(unsafe.Sizeof(r.otherNames[0]))

	return n
}

// writeBlock writes br to shard.
func (shard *pipeTopkProcessorShard) writeBlock(br *blockResult) {
	cs := br.getColumns()

	byFields := shard.ps.byFields

	partitionColumns := shard.partitionColumns[:0]
	for _, f := range shard.ps.partitionByFields {
		c := br.getColumnByName(f)
		partitionColumns = append(partitionColumns, c)
	}
	shard.partitionColumns = partitionColumns

	if len(byFields) == 0 {
		// Sort by all the fields

		byColumnValues := shard.byColumnValues[:0]
		for _, c := range cs {
			values := c.getValues(br)
			byColumnValues = append(byColumnValues, values)
		}
		shard.byColumnValues = byColumnValues
		if !areSameColumns(cs, shard.otherNames) {
			shard.otherNames = nil
		}

		byColumns := slicesutil.SetLength(shard.byColumns, 1)
		byColumnsIsTime := slicesutil.SetLength(shard.byColumnsIsTime, 1)
		bb := bbPool.Get()
		for rowIdx := range br.rowsLen {
			bb.B = bb.B[:0]
			for i, values := range byColumnValues {
				v := values[rowIdx]
				bb.B = marshalJSONKeyValue(bb.B, cs[i].name, v)
				bb.B = append(bb.B, ',')
			}
			byColumns[0] = bytesutil.ToUnsafeString(bb.B)
			byColumnsIsTime[0] = false

			shard.addRow(br, byColumns, byColumnsIsTime, cs, rowIdx, 0)
		}
		bbPool.Put(bb)
		shard.byColumns = byColumns
		shard.byColumnsIsTime = byColumnsIsTime
	} else {
		// Sort by byFields

		byColumnValues := slicesutil.SetLength(shard.byColumnValues, len(byFields))
		byColumnsIsTime := slicesutil.SetLength(shard.byColumnsIsTime, len(byFields))
		for i, bf := range byFields {
			c := br.getColumnByName(bf.name)

			byColumnsIsTime[i] = c.isTime

			var values []string
			if !c.isTime {
				values = c.getValues(br)
			}
			byColumnValues[i] = values
		}
		shard.byColumnValues = byColumnValues
		shard.byColumnsIsTime = byColumnsIsTime

		csOther := shard.csOther[:0]
		for _, c := range cs {
			isByField := false
			for _, bf := range byFields {
				if bf.name == c.name {
					isByField = true
					break
				}
			}
			if !isByField {
				csOther = append(csOther, c)
			}
		}
		shard.csOther = csOther
		if !areSameColumns(csOther, shard.otherNames) {
			shard.otherNames = nil
		}

		// add rows to shard
		byColumns := slicesutil.SetLength(shard.byColumns, len(byFields))
		var timestamps []int64
		if slices.Contains(byColumnsIsTime, true) {
			timestamps = br.getTimestamps()
		}

		t := shard.ps.timeSortedNThreshold
		thresholdTimestamps := timestamps
		if t != nil && !byColumnsIsTime[0] {
			// The pipes in front of the sort pipe keep _time values, but they may convert _time to a string column,
			// so parse the values back.
			var ok bool
			shard.parsedTimestamps, ok = tryParseTimestamps(shard.parsedTimestamps[:0], byColumnValues[0])
			if ok {
				thresholdTimestamps = shard.parsedTimestamps
			} else {
				t = nil
			}
		}
		var threshold int64
		if t != nil {
			threshold = t.load()
		}
		keptTimestamps := shard.keptTimestamps[:0]

		for n := range br.rowsLen {
			rowIdx := n
			if t != nil && t.isDesc {
				// Rows in storage blocks are sorted by _time. Visit them starting from the best rows,
				// so the remaining rows are rejected without copying them once the heap is full.
				rowIdx = br.rowsLen - 1 - n
			}

			if t != nil && t.isWorse(thresholdTimestamps[rowIdx], threshold) {
				// Fast path - the row cannot be returned, since the pipe has already seen enough better rows.
				continue
			}

			for i, values := range byColumnValues {
				v := ""
				if !byColumnsIsTime[i] {
					v = values[rowIdx]
				}
				byColumns[i] = v
			}

			timestamp := int64(0)
			if timestamps != nil {
				timestamp = timestamps[rowIdx]
			}
			if shard.addRow(br, byColumns, byColumnsIsTime, csOther, rowIdx, timestamp) && t != nil {
				keptTimestamps = append(keptTimestamps, thresholdTimestamps[rowIdx])
			}
		}
		shard.byColumns = byColumns

		if len(keptTimestamps) > 0 {
			t.update(keptTimestamps)
		}
		shard.keptTimestamps = keptTimestamps
	}
}

// addRow adds the given row to shard if it is among the best rows.
//
// true is returned if the row has been added.
func (shard *pipeTopkProcessorShard) addRow(br *blockResult, byColumns []string, byColumnsIsTime []bool, csOther []*blockResultColumn, rowIdx int, timestamp int64) bool {
	// Construct partition key
	b := shard.partitionKey[:0]
	for _, c := range shard.partitionColumns {
		v := c.getValueAtRow(br, rowIdx)
		b = encoding.MarshalBytes(b, bytesutil.ToUnsafeBytes(v))
	}
	shard.partitionKey = b

	// Construct a temporary row
	r := &shard.tmpRow
	r.init(byColumns, byColumnsIsTime, timestamp)

	rs := shard.getRowsByPartition(bytesutil.ToUnsafeString(shard.partitionKey))
	maxRows := shard.ps.offset + shard.ps.limit
	if uint64(len(rs.rows)) >= maxRows && !topkLess(shard.ps, r, rs.rows[0]) {
		// Fast path - nothing to add.
		return false
	}

	// Slow path - add r to rs.

	otherValues := slicesutil.SetLength(shard.otherValues, len(csOther))
	for i, c := range csOther {
		otherValues[i] = c.getValueAtRow(br, rowIdx)
	}
	shard.otherValues = otherValues
	if shard.otherNames == nil {
		// Allocate a new slice, since the previously added rows refer to the previous one.
		names := make([]string, len(csOther))
		for i, c := range csOther {
			names[i] = strings.Clone(c.name)
		}
		shard.otherNames = names
	}
	r.otherNames = shard.otherNames
	r.otherValues = otherValues

	// Clone r, so it doesn't refer the original data.
	r = r.clone()
	shard.stateSizeBudget -= r.sizeBytes()

	// Push r to rs.
	if uint64(len(rs.rows)) < maxRows {
		// The heap is needed only for replacing the worst row, so it is built after rs is full.
		rs.rows = append(rs.rows, r)
		if uint64(len(rs.rows)) == maxRows {
			heap.Init(rs)
		}
		shard.stateSizeBudget -= int(unsafe.Sizeof(r))
	} else {
		shard.stateSizeBudget += rs.rows[0].sizeBytes()
		rs.rows[0] = r
		heap.Fix(rs, 0)
	}
	return true
}

func (shard *pipeTopkProcessorShard) getRowsByPartition(partition string) *pipeTopkRows {
	if shard.rowsByPartition == nil {
		shard.rowsByPartition = make(map[string]*pipeTopkRows)
	}
	rs, ok := shard.rowsByPartition[partition]
	if !ok {
		rs = &pipeTopkRows{
			ps: shard.ps,
		}
		partition = strings.Clone(partition)
		shard.rowsByPartition[partition] = rs
		shard.stateSizeBudget -= int(unsafe.Sizeof(*rs)+unsafe.Sizeof(rs)) + len(partition)
	}
	return rs
}

func (shard *pipeTopkProcessorShard) sortRows(stopCh <-chan struct{}) {
	for _, rs := range shard.rowsByPartition {
		if needStop(stopCh) {
			return
		}
		rows := rs.rows
		sort.Slice(rows, func(i, j int) bool {
			return topkLess(shard.ps, rows[i], rows[j])
		})
	}
}

func (ptp *pipeTopkProcessor) writeBlock(workerID uint, br *blockResult) {
	if br.rowsLen == 0 {
		return
	}

	shard := ptp.shards.Get(workerID)

	shard.writeBlock(br)

	if !ptp.mem.refill(&shard.stateSizeBudget) {
		// Stop processing new blocks, so the state doesn't grow further.
		// flush() will return the query memory limit error.
		ptp.cancel()
	}
}

func (ptp *pipeTopkProcessor) flush() error {
	defer ptp.mem.release()

	if ptp.mem.failed.Load() {
		return fmt.Errorf("cannot calculate [%s]: %w", ptp.ps.String(), queryMemoryLimitError())
	}

	if needStop(ptp.stopCh) {
		return nil
	}

	// Sort every shard in parallel
	shards := ptp.shards.All()
	if len(shards) == 0 {
		return nil
	}

	var wg sync.WaitGroup
	for _, shard := range shards {
		wg.Go(func() {
			shard.sortRows(ptp.stopCh)
		})
	}
	wg.Wait()

	if needStop(ptp.stopCh) {
		return nil
	}

	// Obtain all the partition keys
	partitionKeysMap := make(map[string]struct{})
	var partitionKeys []string
	for _, shard := range shards {
		for k := range shard.rowsByPartition {
			if _, ok := partitionKeysMap[k]; !ok {
				partitionKeysMap[k] = struct{}{}
				partitionKeys = append(partitionKeys, k)
			}
		}
	}
	sort.Strings(partitionKeys)

	// Merge sorted results across shards per each partitionKey
	for _, k := range partitionKeys {
		if needStop(ptp.stopCh) {
			return nil
		}
		var rss []*pipeTopkRows
		for _, shard := range shards {
			rs, ok := shard.rowsByPartition[k]
			if ok && len(rs.rows) > 0 {
				rss = append(rss, rs)
			}
		}
		ptp.mergeAndFlushRows(rss)
	}

	return nil
}

func (ptp *pipeTopkProcessor) mergeAndFlushRows(rss []*pipeTopkRows) {
	if len(rss) == 0 {
		return
	}
	rsh := pipeTopkRowsHeap(rss)

	heap.Init(&rsh)

	wctx := &pipeTopkWriteContext{
		ptp: ptp,
	}
	shardNextIdx := 0

	for len(rsh) > 1 {
		rs := rsh[0]
		if !wctx.writeNextRow(rs) {
			break
		}

		if rs.rowNext >= len(rs.rows) {
			_ = heap.Pop(&rsh)
			shardNextIdx = 0

			if needStop(ptp.stopCh) {
				return
			}

			continue
		}

		if shardNextIdx == 0 {
			shardNextIdx = 1
			if len(rsh) > 2 && rsh.Less(2, 1) {
				shardNextIdx = 2
			}
		}

		if rsh.Less(shardNextIdx, 0) {
			heap.Fix(&rsh, 0)
			shardNextIdx = 0

			if needStop(ptp.stopCh) {
				return
			}
		}
	}
	if len(rsh) == 1 {
		rs := rsh[0]
		for rs.rowNext < len(rs.rows) {
			if !wctx.writeNextRow(rs) {
				break
			}
		}
	}
	wctx.flush()
}

type pipeTopkWriteContext struct {
	ptp *pipeTopkProcessor
	rcs []resultColumn
	br  blockResult

	// buf is a temporary buffer for non-flushed block.
	buf []byte

	// rowsWritten is the total number of rows passed to writeNextRow.
	rowsWritten uint64

	// rowsCount is the number of rows in the current block
	rowsCount int

	// valuesLen is the total length of values in the current block
	valuesLen int
}

func (wctx *pipeTopkWriteContext) writeNextRow(rs *pipeTopkRows) bool {
	ps := rs.ps
	rankFieldName := ps.rankFieldName
	rankFields := 0
	if rankFieldName != "" {
		rankFields = 1
	}

	rowIdx := rs.rowNext
	rs.rowNext++

	wctx.rowsWritten++
	if wctx.rowsWritten <= ps.offset {
		return true
	}
	if wctx.rowsWritten > ps.offset+ps.limit {
		return false
	}

	r := rs.rows[rowIdx]

	byFields := ps.byFields
	rcs := wctx.rcs

	areEqualColumns := len(rcs) == rankFields+len(byFields)+len(r.otherNames)
	if areEqualColumns {
		for i, name := range r.otherNames {
			if rcs[rankFields+len(byFields)+i].name != name {
				areEqualColumns = false
				break
			}
		}
	}
	if !areEqualColumns {
		// send the current block to ppNext and construct a block with new set of columns
		wctx.flush()

		rcs = wctx.rcs[:0]
		if rankFieldName != "" {
			rcs = appendResultColumnWithName(rcs, rankFieldName)
		}
		for _, bf := range byFields {
			rcs = appendResultColumnWithName(rcs, bf.name)
		}
		for _, name := range r.otherNames {
			rcs = appendResultColumnWithName(rcs, name)
		}
		wctx.rcs = rcs
	}

	if rankFieldName != "" {
		bufLen := len(wctx.buf)
		wctx.buf = marshalUint64String(wctx.buf, wctx.rowsWritten)
		v := bytesutil.ToUnsafeString(wctx.buf[bufLen:])
		rcs[0].addValue(v)
	}

	byColumns := r.byColumns
	byColumnsIsTime := r.byColumnsIsTime
	for i := range byFields {
		v := byColumns[i]
		if byColumnsIsTime[i] {
			v = string(marshalTimestampRFC3339NanoString(nil, r.timestamp))
		}
		rcs[rankFields+i].addValue(v)
		wctx.valuesLen += len(v)
	}

	for i, v := range r.otherValues {
		rcs[rankFields+len(byFields)+i].addValue(v)
		wctx.valuesLen += len(v)
	}

	wctx.rowsCount++
	if wctx.valuesLen >= 1_000_000 {
		wctx.flush()
	}

	return true
}

func (wctx *pipeTopkWriteContext) flush() {
	rcs := wctx.rcs
	br := &wctx.br

	wctx.valuesLen = 0

	// Flush rcs to ppNext
	br.setResultColumns(rcs, wctx.rowsCount)
	wctx.rowsCount = 0
	wctx.ptp.ppNext.writeBlock(0, br)
	br.reset()
	for i := range rcs {
		rcs[i].resetValues()
	}
	wctx.buf = wctx.buf[:0]
}

type pipeTopkRowsHeap []*pipeTopkRows

func (rsh *pipeTopkRowsHeap) Len() int {
	return len(*rsh)
}

func (rsh *pipeTopkRowsHeap) Swap(i, j int) {
	a := *rsh
	a[i], a[j] = a[j], a[i]
}

func (rsh *pipeTopkRowsHeap) Less(i, j int) bool {
	a := *rsh
	rsA := a[i]
	rsB := a[j]
	return topkLess(rsA.ps, rsA.rows[rsA.rowNext], rsB.rows[rsB.rowNext])
}

func (rsh *pipeTopkRowsHeap) Push(x any) {
	rs := x.(*pipeTopkRows)
	*rsh = append(*rsh, rs)
}

func (rsh *pipeTopkRowsHeap) Pop() any {
	a := *rsh
	x := a[len(a)-1]
	a[len(a)-1] = nil
	*rsh = a[:len(a)-1]
	return x
}

func topkLess(ps *pipeSort, a, b *pipeTopkRow) bool {
	byFields := ps.byFields

	csA := a.byColumns
	isTimeA := a.byColumnsIsTime

	csB := b.byColumns
	isTimeB := b.byColumnsIsTime

	for i := range csA {
		isDesc := ps.isDesc
		if len(byFields) > 0 && byFields[i].isDesc {
			isDesc = !isDesc
		}

		if isTimeA[i] && isTimeB[i] {
			// Fast path - compare timestamps
			if a.timestamp == b.timestamp {
				continue
			}
			if isDesc {
				return b.timestamp < a.timestamp
			}
			return a.timestamp < b.timestamp
		}

		vA := csA[i]
		vB := csB[i]

		var bb *bytesutil.ByteBuffer

		if isTimeA[i] || isTimeB[i] {
			bb = bbPool.Get()
		}
		if isTimeA[i] {
			bb.B = marshalTimestampRFC3339NanoString(bb.B[:0], a.timestamp)
			vA = bytesutil.ToUnsafeString(bb.B)
		} else if isTimeB[i] {
			bb.B = marshalTimestampRFC3339NanoString(bb.B[:0], b.timestamp)
			vB = bytesutil.ToUnsafeString(bb.B)
		}

		if vA == vB {
			if bb != nil {
				bbPool.Put(bb)
			}
			continue
		}

		if isDesc {
			vA, vB = vB, vA
		}
		ok := lessString(vA, vB)
		if bb != nil {
			bbPool.Put(bb)
		}
		return ok
	}
	return false
}

func lessString(a, b string) bool {
	if a == b {
		return false
	}

	if iA, okA := tryParseInt64(a); okA {
		if iB, okB := tryParseInt64(b); okB {
			return iA < iB
		}
	}

	if uA, okA := tryParseUint64(a); okA {
		if uB, okB := tryParseUint64(b); okB {
			return uA < uB
		}
	}

	if tsA, okA := TryParseTimestampRFC3339Nano(a); okA {
		if tsB, okB := TryParseTimestampRFC3339Nano(b); okB {
			return tsA < tsB
		}
	}

	if fA, okA := tryParseNumber(a); okA {
		if fB, okB := tryParseNumber(b); okB {
			return fA < fB
		}
	}

	return stringsutil.LessNatural(a, b)
}
