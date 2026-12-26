package logstorage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/cespare/xxhash/v2"
)

// PlacementUnknown is the placement for logs, which may be stored at any storage node.
const PlacementUnknown = "?"

// placementClassVersion must be changed every time GetPlacementClass changes.
const placementClassVersion = "1"

// maxPlacementClassesModulus is the maximum modulus for placement classes of logs stored at multiple storage nodes.
const maxPlacementClassesModulus = 4096

// GetPlacementClass returns the placement class of logs with the given routing field value spread among n storage nodes.
func GetPlacementClass(value string, n uint64) uint64 {
	return xxhash.Sum64String(value) % n
}

// GetPlacementElements returns placement elements for logs spread among n storage nodes by GetPlacementClass for routingField values.
func GetPlacementElements(routingField string, n int) []string {
	elems := make([]string, n)
	for i := range elems {
		elems[i] = fmt.Sprintf("%s@%s/%d#%d", routingField, placementClassVersion, n, i)
	}
	return elems
}

// parsePlacementElement returns routing field, the number of storage nodes and the placement class from the placement element returned by GetPlacementElements.
func parsePlacementElement(elem string) (string, uint64, uint64, bool) {
	n := strings.LastIndexByte(elem, '@')
	if n < 0 {
		return "", 0, 0, false
	}
	routingField := elem[:n]
	version, tail, ok := strings.Cut(elem[n+1:], "/")
	if !ok || version != placementClassVersion {
		return "", 0, 0, false
	}
	nodesStr, classStr, ok := strings.Cut(tail, "#")
	if !ok {
		return "", 0, 0, false
	}
	nodes, err := strconv.ParseUint(nodesStr, 10, 64)
	if err != nil || nodes == 0 {
		return "", 0, 0, false
	}
	class, err := strconv.ParseUint(classStr, 10, 64)
	if err != nil || class >= nodes {
		return "", 0, 0, false
	}
	return routingField, nodes, class, true
}

// AppendPlacementElement appends elem to the given placement.
//
// The placement describes how logs were spread among storage nodes. It contains comma-separated elements
// for every node, which spread the logs among its storage nodes, starting from the top-level node.
func AppendPlacementElement(placement, elem string) string {
	if placement == PlacementUnknown {
		return placement
	}
	if placement == "" {
		return elem
	}
	return placement + "," + elem
}

// TrimPlacements removes the last element from the given placements.
//
// The returned placements are sorted and deduplicated.
func TrimPlacements(placements []string) []string {
	m := make(map[string]struct{}, len(placements))
	for _, placement := range placements {
		if placement != PlacementUnknown {
			n := strings.LastIndexByte(placement, ',')
			placement = placement[:max(n, 0)]
		}
		m[placement] = struct{}{}
	}
	return getSortedKeys(m)
}

// MergePlacements returns sorted and deduplicated placements from a.
func MergePlacements(a [][]string) []string {
	m := make(map[string]struct{})
	for _, placements := range a {
		for _, placement := range placements {
			m[placement] = struct{}{}
		}
	}
	return getSortedKeys(m)
}

// placementClasses describes how logs were spread among storage nodes.
type placementClasses struct {
	// routingField is the field used for spreading logs among storage nodes if isRouted is set.
	routingField string

	// isRouted is set if logs were spread among storage nodes by the inserting node.
	isRouted bool

	// n is the modulus for splitClasses.
	n uint64

	// splitClasses contains sorted placement classes modulo n for logs, which may be stored at multiple storage nodes.
	splitClasses []uint64

	// isAllSplit is set if all the logs may be stored at multiple storage nodes.
	isAllSplit bool
}

// getPlacementClasses returns placement classes for logs stored at storage nodes with the given nodesPlacements, or false if logs may be spread in unknown ways.
func getPlacementClasses(nodesPlacements [][]string, requireRouting bool) (*placementClasses, bool) {
	type class struct {
		n   uint64
		idx uint64
	}

	pcs := &placementClasses{}
	hasUnrouted := false
	nodesClasses := make([][]class, len(nodesPlacements))
	for nodeIdx, placements := range nodesPlacements {
		for _, placement := range placements {
			if placement == PlacementUnknown {
				return nil, false
			}
			elem := placement[strings.LastIndexByte(placement, ',')+1:]
			if elem == "" {
				hasUnrouted = true
				continue
			}
			field, n, idx, ok := parsePlacementElement(elem)
			if !ok {
				return nil, false
			}
			if pcs.isRouted && field != pcs.routingField {
				// The logs were spread by different fields
				return nil, false
			}
			pcs.routingField, pcs.isRouted = field, true
			nodesClasses[nodeIdx] = append(nodesClasses[nodeIdx], class{n: n, idx: idx})
		}
	}
	if hasUnrouted && (pcs.isRouted || requireRouting) {
		return nil, false
	}
	if !pcs.isRouted {
		return pcs, true
	}

	modulus := uint64(1)
	for _, classes := range nodesClasses {
		for _, c := range classes {
			modulus = modulus / gcd(modulus, c.n) * c.n
			if modulus > maxPlacementClassesModulus {
				return nil, false
			}
		}
	}

	nodesPerClass := make([]int, modulus)
	isNodeClass := make([]bool, modulus)
	for _, classes := range nodesClasses {
		clear(isNodeClass)
		for _, c := range classes {
			for i := c.idx; i < modulus; i += c.n {
				isNodeClass[i] = true
			}
		}
		for i, ok := range isNodeClass {
			if ok {
				nodesPerClass[i]++
			}
		}
	}

	storedClasses := 0
	for i, nodes := range nodesPerClass {
		if nodes > 0 {
			storedClasses++
		}
		if nodes > 1 {
			pcs.splitClasses = append(pcs.splitClasses, uint64(i))
		}
	}
	if len(pcs.splitClasses) > 0 {
		pcs.n = modulus
		pcs.isAllSplit = len(pcs.splitClasses) == storedClasses
	}
	return pcs, true
}

func gcd(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func getSortedKeys[V any](m map[string]V) []string {
	a := make([]string, 0, len(m))
	for k := range m {
		a = append(a, k)
	}
	sort.Strings(a)
	return a
}

// maxPlacementTimeRanges is the maximum number of time ranges per placement in a partition.
const maxPlacementTimeRanges = 64

// placementTimeRangeMergeGap is the maximum gap between time ranges with the same placement, which are merged into a single time range.
const placementTimeRangeMergeGap = 5 * nsecsPerSecond

// placementTimeRange is the time range for logs with the same placement.
type placementTimeRange struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// addPlacementTimeRange adds tr to the sorted trs with gaps exceeding placementTimeRangeMergeGap.
//
// It returns false if trs already cover tr.
func addPlacementTimeRange(trs []placementTimeRange, tr placementTimeRange) ([]placementTimeRange, bool) {
	for _, x := range trs {
		if x.Start <= tr.Start && tr.End <= x.End {
			return trs, false
		}
	}

	n := sort.Search(len(trs), func(i int) bool {
		return trs[i].Start > tr.Start
	})
	a := make([]placementTimeRange, 0, len(trs)+1)
	a = append(a, trs[:n]...)
	a = append(a, tr)
	a = append(a, trs[n:]...)

	result := a[:1]
	for _, x := range a[1:] {
		last := &result[len(result)-1]
		if x.Start <= last.End+placementTimeRangeMergeGap {
			last.End = max(last.End, x.End)
		} else {
			result = append(result, x)
		}
	}

	for len(result) > maxPlacementTimeRanges {
		minIdx := 0
		for i := 1; i < len(result)-1; i++ {
			if result[i+1].Start-result[i].End < result[minIdx+1].Start-result[minIdx].End {
				minIdx = i
			}
		}
		result[minIdx].End = result[minIdx+1].End
		result = append(result[:minIdx+1], result[minIdx+2:]...)
	}

	return result, true
}

// partitionPlacement tracks placements for the logs stored in a partition.
type partitionPlacement struct {
	// path is the path to the file with placements.
	path string

	// flushLock serializes writing placements to path.
	flushLock sync.Mutex

	mu sync.Mutex

	// m maps placements for the logs stored in a partition to their time ranges. It is nil if the placements are unknown.
	m map[string][]placementTimeRange

	// isDirty is set if m contains changes, which aren't written to path yet.
	isDirty bool

	// isMissing is set if path is missing. It is reset by mustInitMissing.
	isMissing bool
}

func mustCreatePartitionPlacement(partitionPath string) {
	mustWritePlacement(filepath.Join(partitionPath, placementFilename), mustMarshalPlacement(nil))
}

func mustOpenPartitionPlacement(partitionPath string) *partitionPlacement {
	path := filepath.Join(partitionPath, placementFilename)
	pp := &partitionPlacement{
		path: path,
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			logger.Panicf("FATAL: cannot read %s: %s", path, err)
		}
		// The partition was created before placements were tracked. See mustInitMissing.
		pp.isMissing = true
		return pp
	}
	m := make(map[string][]placementTimeRange)
	if err := json.Unmarshal(data, &m); err != nil {
		logger.Panicf("FATAL: cannot parse %s: %s", path, err)
	}
	pp.m = m
	return pp
}

// mustInitMissing marks the existing logs on the [start..end] time range as having unknown placement if the placement file is missing.
func (pp *partitionPlacement) mustInitMissing(start, end int64) {
	if !pp.isMissing {
		return
	}
	pp.isMissing = false

	m := make(map[string][]placementTimeRange)
	if start <= end {
		m[PlacementUnknown] = []placementTimeRange{{
			Start: start,
			End:   end,
		}}
	}

	pp.mu.Lock()
	pp.m = m
	pp.isDirty = true
	pp.mu.Unlock()

	pp.mustFlush()
	logger.Infof("created missing %s with unknown placement for the existing logs", pp.path)
}

// add registers the given placement for the logs on the [start..end] time range.
//
// The registered placements are written to disk by mustFlush.
func (pp *partitionPlacement) add(placement string, start, end int64) {
	pp.mu.Lock()
	defer pp.mu.Unlock()

	if pp.m == nil {
		return
	}
	trs, ok := addPlacementTimeRange(pp.m[placement], placementTimeRange{
		Start: start,
		End:   end,
	})
	if ok {
		pp.m[placement] = trs
		pp.isDirty = true
	}
}

// mustFlush writes the placements registered via add to disk.
//
// It must be called before making the added logs persistent.
func (pp *partitionPlacement) mustFlush() {
	pp.flushLock.Lock()
	defer pp.flushLock.Unlock()

	pp.mu.Lock()
	if !pp.isDirty {
		pp.mu.Unlock()
		return
	}
	data := mustMarshalPlacement(pp.m)
	pp.isDirty = false
	pp.mu.Unlock()

	mustWritePlacement(pp.path, data)
}

// getPlacements returns sorted placements for the logs on the [start..end] time range.
func (pp *partitionPlacement) getPlacements(start, end int64) []string {
	var placements []string
	pp.visitPlacements(start, end, func(placement string) bool {
		placements = append(placements, placement)
		return true
	})
	sort.Strings(placements)
	return placements
}

// visitPlacements calls f for placements of the logs on the [start..end] time range until f returns false.
func (pp *partitionPlacement) visitPlacements(start, end int64, f func(placement string) bool) {
	pp.mu.Lock()
	defer pp.mu.Unlock()

	if pp.m == nil {
		f(PlacementUnknown)
		return
	}
	for placement, trs := range pp.m {
		for _, tr := range trs {
			if tr.Start <= end && start <= tr.End {
				if !f(placement) {
					return
				}
				break
			}
		}
	}
}

func (pp *partitionPlacement) mustCreateSnapshotAt(dstDir string) {
	pp.mu.Lock()
	if pp.m == nil {
		pp.mu.Unlock()
		return
	}
	data := mustMarshalPlacement(pp.m)
	pp.mu.Unlock()

	mustWritePlacement(filepath.Join(dstDir, placementFilename), data)
}

func mustMarshalPlacement(m map[string][]placementTimeRange) []byte {
	if m == nil {
		m = map[string][]placementTimeRange{}
	}
	data, err := json.Marshal(m)
	if err != nil {
		logger.Panicf("BUG: cannot marshal placements: %s", err)
	}
	return data
}

func mustWritePlacement(path string, data []byte) {
	fs.MustWriteAtomic(path, data, true)
}

// GetPlacements returns sorted placements on the [start..end] time range.
func (s *Storage) GetPlacements(ctx context.Context, start, end int64) ([]string, error) {
	minDay := start / nsecsPerDay
	maxDay := end / nsecsPerDay

	s.partitionsLock.Lock()
	var ptws []*partitionWrapper
	for _, ptw := range s.partitions {
		if ptw.day >= minDay && ptw.day <= maxDay {
			ptw.incRef()
			ptws = append(ptws, ptw)
		}
	}
	s.partitionsLock.Unlock()

	defer func() {
		for _, ptw := range ptws {
			ptw.decRef()
		}
	}()

	a := make([][]string, 0, len(ptws))
	for _, ptw := range ptws {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		a = append(a, ptw.pt.placement.getPlacements(start, end))
	}
	return MergePlacements(a), nil
}
