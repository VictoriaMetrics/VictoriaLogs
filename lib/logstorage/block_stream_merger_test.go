package logstorage

import (
	"testing"
)

func TestDeleteFastPathDropWholeBlock(t *testing.T) {
	// Create a block with 1000 rows
	var lr logRows
	lr.mustAddRows(newTestLogRows(1, 1000, 0))
	mp := getInmemoryPart()
	defer putInmemoryPart(mp)
	mp.mustInitFromRows(&lr)

	bsr := getBlockStreamReader()
	defer putBlockStreamReader(bsr)
	bsr.MustInitFromInmemoryPart(mp)
	if !bsr.NextBlock() {
		t.Fatalf("missing block")
	}
	bd := &bsr.blockData
	start, end := bd.timestampsData.minTimestamp, bd.timestampsData.maxTimestamp

	f := func(filterStr string, minTimestamp, maxTimestamp int64, resultExpected bool) {
		t.Helper()

		pf, err := ParseFilter(filterStr)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		bsm := getBlockStreamMerger()
		defer putBlockStreamMerger(bsm)
		bsm.mustInit(nil, nil, nil, &partitionSearchOptions{
			tenantIDs: []TenantID{bd.streamID.tenantID},
			filter:    pf.f,
			cso: &commonSearchOptions{
				minTimestamp: minTimestamp,
				maxTimestamp: maxTimestamp,
			},
		})

		if result := bsm.canDropWholeBlock(bd); result != resultExpected {
			t.Fatalf("unexpected result for %q on [%d, %d]; got %v; want %v", filterStr, minTimestamp, maxTimestamp, result, resultExpected)
		}
		if !resultExpected {
			return
		}

		// Verify that the block is dropped without unpacking
		bsm.mustWriteBlock(bd)
		if bsm.sbu != nil || bsm.bd.rowsCount > 0 {
			t.Fatalf("the block must be dropped without unpacking")
		}
	}

	// The time range covers the whole block
	f("*", start, end, true)
	f("_time:5m", start, end, true)
	f("_time:5m _time:1h", start-1, end+1, true)

	// The time range covers only a part of the block
	f("*", start+1, end, false)
	f("*", start, end-1, false)

	// The time range is outside the block
	f("*", start-2, start-1, false)

	// The filter depends on log fields
	f("job:=foobar", start, end, false)
	f("_time:5m job:=foobar", start, end, false)
}
