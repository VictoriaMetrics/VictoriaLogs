package logstorage

import (
	"math"
	"testing"
)

func TestDeleteDropRowsMemoryUsage(t *testing.T) {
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

	// Delete all the rows in the block
	f, err := ParseFilter("job:=foobar")
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	bsm := getBlockStreamMerger()
	defer putBlockStreamMerger(bsm)
	bsm.mustInit(nil, nil, nil, &partitionSearchOptions{
		tenantIDs: []TenantID{bd.streamID.tenantID},
		filter:    f.f,
		cso: &commonSearchOptions{
			minTimestamp: math.MinInt64,
			maxTimestamp: math.MaxInt64,
		},
	})

	// Verify that the memory for the deleted rows is released when merging many blocks of the same stream
	for i := range 100 {
		bsm.mustMergeRows(bd)
		if bsm.sbu != nil && len(bsm.sbu.data) > 2*maxUncompressedBlockSize {
			t.Fatalf("memory leak after deleting %d blocks: %d bytes are still in use", i+1, len(bsm.sbu.data))
		}
	}
}
