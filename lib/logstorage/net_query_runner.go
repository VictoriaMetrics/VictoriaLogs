package logstorage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/atomicutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/contextutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// RunNetQueryFunc must run qctx and pass the query results to writeBlock.
type RunNetQueryFunc func(qctx *QueryContext, writeBlock WriteDataBlockFunc) error

// NetQueryRunner is a runner for distributed query.
type NetQueryRunner struct {
	// qctx is the query context.
	qctx *QueryContext

	// runQuery is used for executing subqueries.
	runQuery runQueryFunc

	// writeBlock is the function for writing the resulting data block.
	writeBlock writeBlockResultFunc

	// colocatedFields describes how logs are distributed among remote storage nodes.
	colocatedFields *colocatedFields

	// getPlacements returns placements per remote storage node.
	getPlacements GetPlacementsFunc

	// requireRouting is set if the logs must be spread among remote storage nodes by the inserting node.
	requireRouting bool
}

// GetPlacementsFunc must return placements per remote storage node on the [start..end] time range.
type GetPlacementsFunc func(ctx context.Context, start, end int64) ([][]string, error)

// SetColocatedFields allows executing query parts at remote storage nodes in full
// if all the logs with the same value of any field from a single item in groups are stored at a single storage node.
//
// The query is executed in the usual way if the placements returned by getPlacements on the query time range
// show that the logs may be spread among remote storage nodes in different ways.
// If the logs were spread among remote storage nodes by some field, then only groups with this field are used.
// If requireRouting is set, then the query is executed in the usual way if the logs weren't spread among remote storage nodes by the inserting node.
func (nqr *NetQueryRunner) SetColocatedFields(groups [][]string, getPlacements GetPlacementsFunc, requireRouting bool) {
	nqr.colocatedFields = newColocatedFields(groups)
	nqr.getPlacements = getPlacements
	nqr.requireRouting = requireRouting
}

// NewNetQueryRunner creates a new NetQueryRunner for the given qctx.
//
// runNetQuery is used for running distributed query.
// qctx results are sent to writeNetBlock.
func NewNetQueryRunner(qctx *QueryContext, runNetQuery RunNetQueryFunc, writeNetBlock WriteDataBlockFunc) *NetQueryRunner {
	runQuery := func(qctx *QueryContext, writeBlock writeBlockResultFunc) error {
		writeNetBlock := writeBlock.newDataBlockWriter()
		return runNetQuery(qctx, writeNetBlock)
	}

	writeBlock := writeNetBlock.newBlockResultWriter()

	nqr := &NetQueryRunner{
		qctx:       qctx,
		runQuery:   runQuery,
		writeBlock: writeBlock,
	}
	return nqr
}

// Run runs the nqr query.
//
// The concurrency limits the number of concurrent goroutines, which process the query results at the local host.
//
// netSearch must execute the given query q at remote storage nodes and pass results to writeBlock.
func (nqr *NetQueryRunner) Run(ctx context.Context, concurrency int, netSearch func(stopCh <-chan struct{}, q *Query, writeBlock WriteDataBlockFunc) error) error {
	qctx := nqr.qctx.WithContext(ctx)

	ce := nqr.getColocatedExecution(qctx)

	var isWritten atomic.Bool
	err := nqr.run(qctx, concurrency, netSearch, ce, &isWritten)
	if ce != nil && errors.Is(err, errPlacementsChanged) && !isWritten.Load() {
		return nqr.run(qctx, concurrency, netSearch, nil, &isWritten)
	}
	return err
}

// colocatedExecution describes the execution of the query with colocated fields.
type colocatedExecution struct {
	cf *colocatedFields
	pc *placementsCheck

	// fSplit matches logs, which may be stored at multiple storage nodes, so they are processed in the usual way.
	fSplit *filterPlacementClasses
}

func (nqr *NetQueryRunner) run(qctx *QueryContext, concurrency int, netSearch func(stopCh <-chan struct{}, q *Query, writeBlock WriteDataBlockFunc) error,
	ce *colocatedExecution, isWritten *atomic.Bool) error {

	var mem queryMemoryReservation
	defer mem.release()

	q := nqr.qctx.Query
	var cf *colocatedFields
	var searchSplit func(stopCh <-chan struct{}, writeBlock writeBlockResultFunc) error
	var inValues map[string][]string
	if ce != nil {
		cf = ce.cf
		if ce.fSplit != nil {
			// Share the results of 'in(<subquery>)' filters between the split and the colocated executions, since they may contain the same subqueries.
			inValues = make(map[string][]string)
			var err error
			searchSplit, err = nqr.initSplitSearch(qctx, concurrency, netSearch, ce, inValues, &mem)
			if err != nil {
				return err
			}
			if searchSplit == nil {
				ce = nil
				cf = nil
			} else {
				q = q.Clone(q.GetTimestamp())
				addPlacementFilter(q, newFilterNot(ce.fSplit))
			}
		}
	}

	qRemote, pipesLocal := splitQueryToRemoteAndLocal(q, cf)

	// Eagerly execute all the subqueries for the remote query
	// and replace them with the query results directly in qRemote.
	// This is needed for proper propagation subquery results to remote storage nodes.
	qctxRemote := qctx.WithQuery(qRemote)
	qRemote, err := initSubqueries(qctxRemote, nqr.runQuery, true, cf, nil, nil, inValues, &mem)
	if err != nil {
		return err
	}

	// Initialize subqueries inside local parts.
	// There is no need in eager execution of all the subqueries such as union (...)
	// since it is OK to execute them lazily.
	qLocal, err := ParseQuery("*")
	if err != nil {
		logger.Panicf("BUG: cannot parse '*' query: %s", err)
	}
	qLocal.pipes = pipesLocal
	qctxLocal := qctx.WithQuery(qLocal)
	qLocal, err = initSubqueries(qctxLocal, nqr.runQuery, false, nil, nil, nil, inValues, &mem)
	if err != nil {
		return err
	}

	search := func(stopCh <-chan struct{}, writeBlockToPipes writeBlockResultFunc) error {
		ctxSearch, cancel := contextutil.NewStopChanContext(stopCh)
		defer cancel()

		var errSplit error
		var wg sync.WaitGroup
		if searchSplit != nil {
			var writeBlockSplit writeBlockResultFunc
			if len(qLocal.pipes) > 0 {
				// The local pipes may overwrite the results with the same workerID, so pass the split results with workerIDs after the storage nodes.
				workerIDOffset := uint(len(ce.pc.nodesPlacements))
				writeBlockSplit = func(workerID uint, br *blockResult) {
					writeBlockToPipes(workerIDOffset+workerID, br)
				}
			} else {
				// Both searches may pass the same workerID to writeBlockToPipes, so serialize the calls per workerID.
				var workerLocks atomicutil.Slice[sync.Mutex]
				writeBlock := writeBlockToPipes
				writeBlockToPipes = func(workerID uint, br *blockResult) {
					mu := workerLocks.Get(workerID)
					mu.Lock()
					writeBlock(workerID, br)
					mu.Unlock()
				}
				writeBlockSplit = writeBlockToPipes
			}
			wg.Go(func() {
				errSplit = searchSplit(ctxSearch.Done(), writeBlockSplit)
				if errSplit != nil {
					cancel()
				}
			})
		}

		writeNetBlock := writeBlockToPipes.newDataBlockWriter()
		err := netSearch(ctxSearch.Done(), qRemote, writeNetBlock)
		if err != nil {
			cancel()
		}
		wg.Wait()

		if err == nil {
			err = errSplit
		}
		if err != nil {
			return err
		}
		if ce != nil {
			return nqr.verifyPlacements(qctx.Context, ce.pc)
		}
		return nil
	}

	writeBlock := func(workerID uint, br *blockResult) {
		isWritten.Store(true)
		nqr.writeBlock(workerID, br)
	}

	return runPipes(qctx, qLocal.pipes, search, writeBlock, concurrency)
}

// initSplitSearch returns the function, which passes the results for logs matching ce.fSplit to the local pipes of the query executed with ce.cf, or nil if it is impossible.
func (nqr *NetQueryRunner) initSplitSearch(qctx *QueryContext, concurrency int, netSearch func(stopCh <-chan struct{}, q *Query, writeBlock WriteDataBlockFunc) error,
	ce *colocatedExecution, inValues map[string][]string, mem *queryMemoryReservation) (func(stopCh <-chan struct{}, writeBlock writeBlockResultFunc) error, error) {

	q := nqr.qctx.Query.Clone(nqr.qctx.Query.GetTimestamp())
	addPlacementFilter(q, ce.fSplit)
	addPlacementClassesFilterToJoins(q, ce.cf, ce.fSplit)

	qRemote, pipesLocal, ok := splitQueryToRemoteAndLocalForColocated(q, ce.cf)
	if !ok {
		return nil, nil
	}

	qRemote, err := initSubqueries(qctx.WithQuery(qRemote), nqr.runQuery, true, nil, ce.fSplit, ce.cf, inValues, mem)
	if err != nil {
		return nil, err
	}

	qLocal, err := ParseQuery("*")
	if err != nil {
		logger.Panicf("BUG: cannot parse '*' query: %s", err)
	}
	qLocal.pipes = pipesLocal
	qLocal, err = initSubqueries(qctx.WithQuery(qLocal), nqr.runQuery, false, nil, nil, nil, inValues, mem)
	if err != nil {
		return nil, err
	}

	searchSplit := func(stopCh <-chan struct{}, writeBlock writeBlockResultFunc) error {
		ctxSearch, cancel := contextutil.NewStopChanContext(stopCh)
		defer cancel()

		search := func(stopCh <-chan struct{}, writeBlockToPipes writeBlockResultFunc) error {
			writeNetBlock := writeBlockToPipes.newDataBlockWriter()
			return netSearch(stopCh, qRemote, writeNetBlock)
		}
		return runPipes(qctx.WithContext(ctxSearch), qLocal.pipes, search, writeBlock, concurrency)
	}
	return searchSplit, nil
}

// addPlacementClassesFilter adds f to q and to its subqueries, which return values of colocated fields for in(...) filters.
func addPlacementClassesFilter(q *Query, cf *colocatedFields, f *filterPlacementClasses) {
	visitFunc := func(fx filter) bool {
		switch t := fx.(type) {
		case *filterGeneric:
			if t.hasFilterInWithQuery() && cf.canExecuteFilterGenericAtStorageNodes(t) {
				addPlacementClassesFilter(t.f.(*filterIn).values.q, cf.stored(), f)
			}
		case *filterStreamID:
			if t.q != nil && cf.canExecuteFilterStreamIDAtStorageNodes(t) {
				addPlacementClassesFilter(t.q, cf.stored(), f)
			}
		}
		return false
	}
	visitFilterRecursive(q.f, visitFunc)
	addPlacementFilter(q, f)
}

// addPlacementFilter adds f after the remaining filters of q, so it checks only the logs matching the remaining filters.
//
// Blocks are skipped by f before applying the remaining filters. See mayMatchBlockByPlacement.
func addPlacementFilter(q *Query, f filter) {
	q.f = newFilterAnd([]filter{q.f, f})
	q.optimizeNoSubqueries()
}

// addPlacementClassesFilterToJoins adds f to the subqueries of join pipes in q, which can be executed at storage nodes with cf.
func addPlacementClassesFilterToJoins(q *Query, cf *colocatedFields, f *filterPlacementClasses) {
	timestamp := q.GetTimestamp()
	for i, p := range q.pipes {
		if cf == nil {
			return
		}
		if pj, ok := p.(*pipeJoin); ok && pj.canExecuteAtStorageNodes(cf) {
			pjNew := *pj
			pjNew.q = pj.q.Clone(pj.q.GetTimestamp())
			addPlacementClassesFilter(pjNew.q, cf.stored(), f)
			q.pipes[i] = &pjNew
			p = &pjNew
		}
		_, _, cf = p.splitToRemoteAndLocal(timestamp, cf, q.pipes[i+1:])
	}
}

// splitQueryToRemoteAndLocalForColocated splits q into remotely executed query and into locally executed pipes, which return the results of the remote query for q split with cf.
func splitQueryToRemoteAndLocalForColocated(q *Query, cf *colocatedFields) (*Query, []pipe, bool) {
	timestamp := q.GetTimestamp()

	qColocated := q.Clone(timestamp)
	_, nColocated, pRemoteColocated, psLocalColocated := splitPipesToRemoteAndLocal(qColocated, cf)
	pipesLocalColocated := slices.Clone(psLocalColocated)
	if nColocated < len(qColocated.pipes) {
		pipesLocalColocated = append(pipesLocalColocated, qColocated.pipes[nColocated+1:]...)
	}

	qRemote := q.Clone(timestamp)
	qRemote.enablePrintOptions()
	pipes := qRemote.pipes
	pipesRemote, n, pRemote, psLocal := splitPipesToRemoteAndLocal(qRemote, nil)
	if n > nColocated {
		return nil, nil, false
	}

	var pipesLocal []pipe
	if n == nColocated {
		if !arePipesEqual(psLocal, psLocalColocated) || (pRemote == nil) != (pRemoteColocated == nil) || pRemote != nil && pRemote.String() != pRemoteColocated.String() {
			return nil, nil, false
		}
	} else {
		pipesLocal = append(pipesLocal, psLocal...)
		pipesLocal = append(pipesLocal, pipes[n+1:nColocated]...)
		if pRemoteColocated != nil {
			pipesLocal = append(pipesLocal, pRemoteColocated)
		}
	}

	qRemote.DropAllPipes()
	qRemote.pipes = pipesRemote

	if !qRemote.IsFixedOutputFieldsOrder() {
		// Limit fields to select at the remote storage if the output fields aren't fixed.
		pf := getNeededColumns(append(slices.Clone(pipesLocal), pipesLocalColocated...))
		qRemote.addFieldsFilters(pf)
	}

	return qRemote, pipesLocal, true
}

// errPlacementsChanged is returned if the query executed with colocated fields may read logs with new placements.
var errPlacementsChanged = errors.New("cannot verify placements of the logs read by the query")

// placementsCheck contains placements per remote storage node on the [start..end] time range, which allowed executing the query with colocated fields.
type placementsCheck struct {
	start           int64
	end             int64
	nodesPlacements [][]string
}

func (nqr *NetQueryRunner) verifyPlacements(ctx context.Context, pc *placementsCheck) error {
	nodesPlacements, err := nqr.getPlacements(ctx, pc.start, pc.end)
	if err != nil {
		return fmt.Errorf("%w: %w; retry the query", errPlacementsChanged, err)
	}
	if !hasNoNewPlacements(pc.nodesPlacements, nodesPlacements) {
		return fmt.Errorf("%w: logs have been rerouted among storage nodes during the query execution; retry the query", errPlacementsChanged)
	}
	return nil
}

func hasNoNewPlacements(prev, curr [][]string) bool {
	if len(prev) != len(curr) {
		return false
	}
	for i, placements := range curr {
		for _, placement := range placements {
			if !slices.Contains(prev[i], placement) {
				return false
			}
		}
	}
	return true
}

func (nqr *NetQueryRunner) getColocatedExecution(qctx *QueryContext) *colocatedExecution {
	cf := nqr.colocatedFields
	if cf == nil || !isQueryChangedByColocatedFields(nqr.qctx.Query, cf) {
		return nil
	}

	minTimestamp := int64(math.MaxInt64)
	maxTimestamp := int64(math.MinInt64)
	qctx.Query.visitSubqueries(func(q *Query) {
		start, end := q.GetFilterTimeRange()
		minTimestamp = min(minTimestamp, start)
		maxTimestamp = max(maxTimestamp, end)
	})

	nodesPlacements, err := nqr.getPlacements(qctx.Context, minTimestamp, maxTimestamp)
	if err != nil {
		return nil
	}
	pcs, ok := getPlacementClasses(nodesPlacements, nqr.requireRouting)
	if !ok || pcs.isAllSplit {
		return nil
	}

	var fSplit *filterPlacementClasses
	if pcs.isRouted {
		cf = cf.getGroupFor(pcs.routingField)
		if cf == nil {
			return nil
		}
		if len(pcs.splitClasses) > 0 {
			fSplit = newFilterPlacementClasses(cf.getGroupFields(pcs.routingField), pcs.n, pcs.splitClasses)
			if hasOnlyPlacementClasses(nqr.qctx.Query.f, fSplit) {
				return nil
			}
		}
	}

	return &colocatedExecution{
		cf: cf,
		pc: &placementsCheck{
			start:           minTimestamp,
			end:             maxTimestamp,
			nodesPlacements: nodesPlacements,
		},
		fSplit: fSplit,
	}
}

// hasOnlyPlacementClasses returns true if f matches only the logs matching fp.
func hasOnlyPlacementClasses(f filter, fp *filterPlacementClasses) bool {
	filters := []filter{f}
	if fa, ok := f.(*filterAnd); ok {
		filters = fa.filters
	}
	for _, f := range filters {
		fpOther, ok := f.(*filterPlacementClasses)
		if !ok || fpOther.fields[0] != fp.fields[0] {
			continue
		}
		modulus := fp.n / gcd(fp.n, fpOther.n) * fpOther.n
		if modulus > maxPlacementClassesModulus {
			continue
		}
		isSubset := true
		for i := uint64(0); i < modulus; i++ {
			if fpOther.isClass[i%fpOther.n] && !fp.isClass[i%fp.n] {
				isSubset = false
				break
			}
		}
		if isSubset {
			return true
		}
	}
	return false
}

// isQueryChangedByColocatedFields returns true if cf may change the execution of q at remote storage nodes.
//
// It doesn't marshal the q filters, since they may contain big lists of values received from subqueries at upper levels.
func isQueryChangedByColocatedFields(q *Query, cf *colocatedFields) bool {
	if hasFilterInWithQueryRecursive(q) {
		return true
	}

	qPipes := q.cloneShallow()
	qPipes.f = &filterNoop{}
	qPipes.opts.globalFilter = nil

	pipesRemote, pipesLocal := getRemoteAndLocalPipes(qPipes.Clone(q.GetTimestamp()), nil)
	pipesRemoteColocated, pipesLocalColocated := getRemoteAndLocalPipes(qPipes.Clone(q.GetTimestamp()), cf)
	return !arePipesEqual(pipesRemote, pipesRemoteColocated) || !arePipesEqual(pipesLocal, pipesLocalColocated)
}

func arePipesEqual(a, b []pipe) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].String() != b[i].String() {
			return false
		}
	}
	return true
}

func hasFilterInWithQueryRecursive(q *Query) bool {
	found := false
	q.visitSubqueries(func(q *Query) {
		if hasFilterInWithQueryForFilter(q.opts.globalFilter) || hasFilterInWithQueryForFilter(q.f) || hasFilterInWithQueryForPipes(q.pipes) {
			found = true
		}
	})
	return found
}

// splitQueryToRemoteAndLocal splits q into remotely executed query and into locally executed pipes.
//
// cf describes colocated fields at remote storage nodes. It may be nil.
func splitQueryToRemoteAndLocal(q *Query, cf *colocatedFields) (*Query, []pipe) {
	timestamp := q.GetTimestamp()
	qRemote := q.Clone(timestamp)
	qRemote.enablePrintOptions()

	pipesRemote, pipesLocal := getRemoteAndLocalPipes(qRemote, cf)
	qRemote.DropAllPipes()
	qRemote.pipes = pipesRemote

	if !qRemote.IsFixedOutputFieldsOrder() {
		// Limit fields to select at the remote storage if the output fields aren't fixed.
		pf := getNeededColumns(pipesLocal)
		qRemote.addFieldsFilters(pf)
	}

	return qRemote, pipesLocal
}

func getRemoteAndLocalPipes(q *Query, cf *colocatedFields) ([]pipe, []pipe) {
	pipesRemote, n, _, psLocal := splitPipesToRemoteAndLocal(q, cf)
	if n == len(q.pipes) {
		return pipesRemote, nil
	}
	pipesLocal := slices.Clone(psLocal)
	pipesLocal = append(pipesLocal, q.pipes[n+1:]...)
	return pipesRemote, pipesLocal
}

// splitPipesToRemoteAndLocal returns remote pipes, the number n of q pipes executed remotely in full, and the remote and local parts of the n-th q pipe.
func splitPipesToRemoteAndLocal(q *Query, cf *colocatedFields) ([]pipe, int, pipe, []pipe) {
	timestamp := q.GetTimestamp()

	var pipesRemote []pipe
	for i, p := range q.pipes {
		var pRemote pipe
		var psLocal []pipe
		pRemote, psLocal, cf = p.splitToRemoteAndLocal(timestamp, cf, q.pipes[i+1:])
		if pRemote != nil {
			pipesRemote = append(pipesRemote, pRemote)
			if len(psLocal) == 0 {
				continue
			}
		}

		if len(psLocal) == 0 {
			logger.Panicf("BUG: psLocal must be non non-empty here")
		}
		return pipesRemote, i, pRemote, psLocal
	}

	return pipesRemote, len(q.pipes), nil, nil
}
