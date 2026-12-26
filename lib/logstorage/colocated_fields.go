package logstorage

import (
	"fmt"
	"slices"
	"strings"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/prefixfilter"
)

// colocatedFields describes groups of field names. All the logs with the same value of fields from a single group are stored at a single storage node.
type colocatedFields struct {
	// groupIDs maps field names to the ids of their groups.
	groupIDs map[string]int

	// storedGroupIDs maps field names to the ids of their groups for the stored logs.
	//
	// It is used for subqueries, since they read the stored logs.
	storedGroupIDs map[string]int
}

// ParseColocatedFields parses colocated field groups from values.
//
// Every value is a field name or a group of field names delimited by '^^', e.g. `field1^^field2`.
// Empty values are skipped.
func ParseColocatedFields(values []string) ([][]string, error) {
	var groups [][]string
	for _, v := range values {
		if strings.TrimSpace(v) == "" {
			continue
		}
		var group []string
		for _, fieldName := range strings.Split(v, "^^") {
			fieldName = strings.TrimSpace(fieldName)
			if fieldName == "" {
				return nil, fmt.Errorf("empty field name in %q", v)
			}
			group = append(group, fieldName)
		}
		groups = append(groups, group)
	}
	return groups, nil
}

func newColocatedFields(groups [][]string) *colocatedFields {
	groupIDs := make(map[string]int)
	for i, group := range groups {
		for _, fieldName := range group {
			prevID, ok := groupIDs[fieldName]
			if !ok {
				groupIDs[fieldName] = i
				continue
			}
			for k, id := range groupIDs {
				if id == prevID {
					groupIDs[k] = i
				}
			}
		}
	}
	if len(groupIDs) == 0 {
		return nil
	}
	return &colocatedFields{
		groupIDs:       groupIDs,
		storedGroupIDs: groupIDs,
	}
}

// getGroupFor returns cf with only the fields from the group of the given fieldName.
func (cf *colocatedFields) getGroupFor(fieldName string) *colocatedFields {
	id, ok := cf.groupIDs[fieldName]
	if !ok {
		return nil
	}
	groupIDs := make(map[string]int)
	for k, v := range cf.groupIDs {
		if v == id {
			groupIDs[k] = v
		}
	}
	return &colocatedFields{
		groupIDs:       groupIDs,
		storedGroupIDs: groupIDs,
	}
}

func (cf *colocatedFields) withGroupIDs(groupIDs map[string]int) *colocatedFields {
	if len(groupIDs) == 0 {
		return nil
	}
	return &colocatedFields{
		groupIDs:       groupIDs,
		storedGroupIDs: cf.storedGroupIDs,
	}
}

func (cf *colocatedFields) stored() *colocatedFields {
	if cf == nil {
		return nil
	}
	return &colocatedFields{
		groupIDs:       cf.storedGroupIDs,
		storedGroupIDs: cf.storedGroupIDs,
	}
}

func (cf *colocatedFields) getGroupID(fieldName string) (int, bool) {
	if cf == nil {
		return 0, false
	}
	id, ok := cf.groupIDs[fieldName]
	return id, ok
}

func (cf *colocatedFields) hasField(fieldName string) bool {
	_, ok := cf.getGroupID(fieldName)
	return ok
}

func (cf *colocatedFields) hasAnyField(fieldNames []string) bool {
	for _, fieldName := range fieldNames {
		if cf.hasField(fieldName) {
			return true
		}
	}
	return false
}

func (cf *colocatedFields) filter(keep func(fieldName string) bool) *colocatedFields {
	if cf == nil {
		return nil
	}
	groupIDs := make(map[string]int, len(cf.groupIDs))
	for fieldName, id := range cf.groupIDs {
		if keep(fieldName) {
			groupIDs[fieldName] = id
		}
	}
	return cf.withGroupIDs(groupIDs)
}

func (cf *colocatedFields) withoutFields(fieldNames ...string) *colocatedFields {
	return cf.filter(func(fieldName string) bool {
		return !slices.Contains(fieldNames, fieldName)
	})
}

func (cf *colocatedFields) onlyFields(fieldNames []string) *colocatedFields {
	return cf.filter(func(fieldName string) bool {
		return slices.Contains(fieldNames, fieldName)
	})
}

func (cf *colocatedFields) withoutFieldFilters(fieldFilters []string) *colocatedFields {
	return cf.filter(func(fieldName string) bool {
		return !prefixfilter.MatchFilters(fieldFilters, fieldName)
	})
}

func (cf *colocatedFields) onlyFieldFilters(fieldFilters []string) *colocatedFields {
	return cf.filter(func(fieldName string) bool {
		return prefixfilter.MatchFilters(fieldFilters, fieldName)
	})
}

func (cf *colocatedFields) withoutPrefixedFieldFilters(prefix string, fieldFilters []string) *colocatedFields {
	return cf.filter(func(fieldName string) bool {
		if !strings.HasPrefix(fieldName, prefix) {
			return true
		}
		return len(fieldFilters) > 0 && !prefixfilter.MatchFilters(fieldFilters, fieldName[len(prefix):])
	})
}

func (cf *colocatedFields) withCopiedFields(srcFieldFilters, dstFieldFilters []string, deleteSrcFields bool) *colocatedFields {
	if cf == nil {
		return nil
	}
	groupIDs := make(map[string]int, len(cf.groupIDs))
	for fieldName, id := range cf.groupIDs {
		groupIDs[fieldName] = id
	}
	for i, srcFieldFilter := range srcFieldFilters {
		dstFieldFilter := dstFieldFilters[i]

		copied := make(map[string]int)
		for fieldName, id := range groupIDs {
			if prefixfilter.MatchFilter(srcFieldFilter, fieldName) {
				dstFieldName := string(prefixfilter.AppendReplace(nil, srcFieldFilter, dstFieldFilter, fieldName))
				copied[dstFieldName] = id
			}
		}
		for fieldName := range groupIDs {
			if prefixfilter.MatchFilter(dstFieldFilter, fieldName) || deleteSrcFields && prefixfilter.MatchFilter(srcFieldFilter, fieldName) {
				delete(groupIDs, fieldName)
			}
		}
		for fieldName, id := range copied {
			groupIDs[fieldName] = id
		}
	}
	return cf.withGroupIDs(groupIDs)
}

// getQueryOutputAtStorageNodes returns colocated fields at the output of q if q can be executed at storage nodes in full.
func (cf *colocatedFields) getQueryOutputAtStorageNodes(q *Query) (*colocatedFields, bool) {
	if !cf.canExecuteFilterAtStorageNodes(q.opts.globalFilter) || !cf.canExecuteFilterAtStorageNodes(q.f) {
		return nil, false
	}
	timestamp := q.GetTimestamp()
	for i, p := range q.pipes {
		if p.hasFilterInWithQuery() {
			pf, ok := p.(*pipeFilter)
			if !ok || !cf.canExecuteFilterAtStorageNodes(pf.f) {
				return nil, false
			}
		}
		_, psLocal, cfOutput := p.splitToRemoteAndLocal(timestamp, cf, q.pipes[i+1:])
		if len(psLocal) > 0 || cfOutput == nil {
			return nil, false
		}
		cf = cfOutput
	}
	return cf, true
}

// canExecuteSubqueryAtStorageNodes returns true if the logs with the given fieldName value and the rows returned by q
// with the same qFieldName value are stored at the same storage node.
func (cf *colocatedFields) canExecuteSubqueryAtStorageNodes(fieldName string, q *Query, qFieldName string) bool {
	id, ok := cf.getGroupID(fieldName)
	if !ok {
		return false
	}
	cfOutput, ok := cf.stored().getQueryOutputAtStorageNodes(q)
	if !ok {
		return false
	}
	qID, ok := cfOutput.getGroupID(qFieldName)
	return ok && qID == id
}

func (cf *colocatedFields) canExecuteFilterAtStorageNodes(f filter) bool {
	if f == nil {
		return true
	}
	visitFunc := func(f filter) bool {
		switch t := f.(type) {
		case *filterGeneric:
			return t.hasFilterInWithQuery() && !cf.canExecuteFilterGenericAtStorageNodes(t)
		case *filterStreamID:
			return t.q != nil && !cf.canExecuteFilterStreamIDAtStorageNodes(t)
		default:
			return false
		}
	}
	return !visitFilterRecursive(f, visitFunc)
}

func (cf *colocatedFields) canExecuteFilterGenericAtStorageNodes(fg *filterGeneric) bool {
	fi, ok := fg.f.(*filterIn)
	if !ok || fg.isWildcard {
		return false
	}
	return cf.canExecuteSubqueryAtStorageNodes(fg.fieldName, fi.values.q, fi.values.qFieldName)
}

func (cf *colocatedFields) canExecuteFilterStreamIDAtStorageNodes(fs *filterStreamID) bool {
	return cf.canExecuteSubqueryAtStorageNodes("_stream_id", fs.q, fs.qFieldName)
}

// isRowOrderDiscarded returns true if the given pipes return the same results regardless of the order of input rows.
func isRowOrderDiscarded(pipes []pipe) bool {
	for _, p := range pipes {
		if p.isRowOrderDiscarded() {
			return true
		}
		if !p.canReturnTimeSortedNResults() {
			return false
		}
	}
	return false
}

// getGroupFields returns fieldName followed by the remaining sorted fields from its group.
func (cf *colocatedFields) getGroupFields(fieldName string) []string {
	fields := []string{fieldName}
	id, ok := cf.getGroupID(fieldName)
	if !ok {
		return fields
	}
	var others []string
	for k, v := range cf.groupIDs {
		if v == id && k != fieldName {
			others = append(others, k)
		}
	}
	slices.Sort(others)
	return append(fields, others...)
}
