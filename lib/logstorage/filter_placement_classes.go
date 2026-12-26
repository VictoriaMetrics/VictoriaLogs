package logstorage

import (
	"fmt"
	"strings"
	"sync"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/prefixfilter"
)

// filterPlacementClasses matches logs with GetPlacementClass for the first non-empty value of fields modulo n in classes.
//
// Example LogsQL: `_placement_classes("trace_id^^trace_id_idx",4,1,3)`
type filterPlacementClasses struct {
	// fields contains the routing field followed by the fields with the same values.
	fields []string

	n       uint64
	classes []uint64

	isClass []bool

	prefixFilter     prefixfilter.Filter
	prefixFilterOnce sync.Once

	// decisions contains placementDecision per placement of the stored logs.
	decisions sync.Map
}

type placementDecision int

const (
	placementDecisionMixed placementDecision = iota
	placementDecisionAll
	placementDecisionNone
)

func newFilterPlacementClasses(fields []string, n uint64, classes []uint64) *filterPlacementClasses {
	fp := &filterPlacementClasses{
		n:       n,
		classes: classes,
		isClass: make([]bool, n),
	}
	for _, fieldName := range fields {
		fp.fields = append(fp.fields, getCanonicalColumnName(fieldName))
	}
	for _, class := range classes {
		fp.isClass[class] = true
	}
	return fp
}

func (fp *filterPlacementClasses) String() string {
	a := make([]string, 0, len(fp.classes)+2)
	a = append(a, quoteTokenIfNeeded(strings.Join(fp.fields, "^^")), fmt.Sprintf("%d", fp.n))
	for _, class := range fp.classes {
		a = append(a, fmt.Sprintf("%d", class))
	}
	return fmt.Sprintf("_placement_classes(%s)", strings.Join(a, ","))
}

func (fp *filterPlacementClasses) updateNeededFields(pf *prefixfilter.Filter) {
	pf.AddAllowFilters(fp.fields)
}

func (fp *filterPlacementClasses) getPrefixFilter() *prefixfilter.Filter {
	fp.prefixFilterOnce.Do(func() {
		fp.prefixFilter.AddAllowFilters(fp.fields)
	})
	return &fp.prefixFilter
}

func (fp *filterPlacementClasses) matchValue(v string) bool {
	return fp.isClass[GetPlacementClass(v, fp.n)]
}

func (fp *filterPlacementClasses) matchRow(fields []Field) bool {
	for _, fieldName := range fp.fields {
		if v := getFieldValueByName(fields, fieldName); v != "" {
			return fp.matchValue(v)
		}
	}
	return fp.matchValue("")
}

func (fp *filterPlacementClasses) applyToBlockResult(br *blockResult, bm *bitmap) {
	fp.applyToValues(br, bm, func(idx int) int {
		return idx
	})
}

func (fp *filterPlacementClasses) applyToBlockSearch(bs *blockSearch, bm *bitmap) {
	switch fp.getBlockDecision(bs) {
	case placementDecisionAll:
		return
	case placementDecisionNone:
		bm.resetBits()
		return
	}

	br := getBlockResult()
	br.mustInit(bs, bm)
	br.initColumns(fp.getPrefixFilter())

	srcIdx := 0
	fp.applyToValues(br, bm, func(_ int) int {
		idx := srcIdx
		srcIdx++
		return idx
	})

	putBlockResult(br)
}

func (fp *filterPlacementClasses) applyToValues(br *blockResult, bm *bitmap, getValueIdx func(idx int) int) {
	valuesPerField := make([][]string, len(fp.fields))
	for i, fieldName := range fp.fields {
		valuesPerField[i] = br.getColumnByName(fieldName).getValues(br)
	}
	bm.forEachSetBit(func(idx int) bool {
		valueIdx := getValueIdx(idx)
		for _, values := range valuesPerField {
			if v := values[valueIdx]; v != "" {
				return fp.matchValue(v)
			}
		}
		return fp.matchValue("")
	})
}

// getBlockDecision returns the decision for all the logs in bs according to placements of the stored logs.
func (fp *filterPlacementClasses) getBlockDecision(bs *blockSearch) placementDecision {
	if bs.placementDecisionFilter != fp {
		bs.placementDecision = fp.calculateBlockDecision(bs)
		bs.placementDecisionFilter = fp
	}
	return bs.placementDecision
}

func (fp *filterPlacementClasses) calculateBlockDecision(bs *blockSearch) placementDecision {
	pt := bs.bsw.p.pt
	if pt == nil || pt.placement == nil {
		return placementDecisionMixed
	}
	th := &bs.bsw.bh.timestampsHeader

	decision := placementDecision(-1)
	pt.placement.visitPlacements(th.minTimestamp, th.maxTimestamp, func(placement string) bool {
		d := fp.getPlacementDecision(placement)
		if decision < 0 {
			decision = d
		} else if decision != d {
			decision = placementDecisionMixed
		}
		return decision != placementDecisionMixed
	})
	if decision < 0 {
		return placementDecisionMixed
	}
	return decision
}

func (fp *filterPlacementClasses) getPlacementDecision(placement string) placementDecision {
	if v, ok := fp.decisions.Load(placement); ok {
		return v.(placementDecision)
	}
	d := fp.calculatePlacementDecision(placement)
	fp.decisions.Store(placement, d)
	return d
}

// calculatePlacementDecision returns the decision for logs with the given placement, since its elements contain placement classes of these logs.
func (fp *filterPlacementClasses) calculatePlacementDecision(placement string) placementDecision {
	for _, elem := range strings.Split(placement, ",") {
		field, n, class, ok := parsePlacementElement(elem)
		if !ok || field != fp.fields[0] {
			continue
		}
		g := gcd(fp.n, n)
		hasMatch := false
		hasMismatch := false
		for i := class % g; i < fp.n; i += g {
			if fp.isClass[i] {
				hasMatch = true
			} else {
				hasMismatch = true
			}
		}
		if !hasMismatch {
			return placementDecisionAll
		}
		if !hasMatch {
			return placementDecisionNone
		}
	}
	return placementDecisionMixed
}

// mayMatchBlockByPlacement returns false if f cannot match any log in bs according to placements of the stored logs.
func mayMatchBlockByPlacement(f filter, bs *blockSearch) bool {
	switch t := f.(type) {
	case *filterPlacementClasses:
		return t.getBlockDecision(bs) != placementDecisionNone
	case *filterNot:
		if fp, ok := t.f.(*filterPlacementClasses); ok {
			return fp.getBlockDecision(bs) != placementDecisionAll
		}
	}
	return true
}
