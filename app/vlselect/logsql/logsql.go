package logsql

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/atomicutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/flagutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httpserver"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httputil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/timeutil"
	"github.com/VictoriaMetrics/metrics"
	"github.com/cespare/xxhash/v2"
	"github.com/valyala/fastjson"
	"github.com/valyala/quicktemplate"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlstorage"
	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

var (
	maxQueryTimeRange = flagutil.NewExtendedDuration("search.maxQueryTimeRange", "0", "The maximum time range, which can be set in the query sent to querying APIs. "+
		"Queries with bigger time ranges are rejected. See https://docs.victoriametrics.com/victorialogs/querying/#resource-usage-limits")

	allowPartialResponseFlag = flag.Bool("search.allowPartialResponse", false, "Whether to allow returning partial responses when some of vlstorage nodes "+
		"from the -storageNode list are unavailable for querying. This flag works only for cluster setup of VictoriaLogs. "+
		"See https://docs.victoriametrics.com/victorialogs/querying/#partial-responses")

	maxQueryLen = flagutil.NewBytes("search.maxQueryLen", 16*1024, "The maximum length in bytes of 'query', 'extra_filters' and 'extra_stream_filters' query args, which can be passed to /select/* endpoints")
)

// ProcessQueryTimeRangeRequest handles /select/logsql/query_time_range request.
//
// This request returns JSON object with "start" and "end" fields containing
// the really selected time range by the provided query in RFC3339Nano format.
// This is needed for https://github.com/VictoriaMetrics/VictoriaLogs/issues/558#issuecomment-3527811816
//
// The format of the returned JSON:
//
//	{
//	  "start":"YYYY-MM-DDThh:mm:sss.nnnnnnnnnZ",
//	  "end":"YYYY-MM-DDThh:mm:sss.nnnnnnnnnZ",
//	  "hasTimeFilter":true|false
//	}
func ProcessQueryTimeRangeRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	minTimestamp, maxTimestamp, hasTimeFilter, err := parseQueryTimeRangeArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	startStr := timestampToRFC3339Nano(minTimestamp)
	endStr := timestampToRFC3339Nano(maxTimestamp)
	fmt.Fprintf(w, `{"start":%q,"end":%q,"hasTimeFilter":%t}`, startStr, endStr, hasTimeFilter)
}

func parseQueryTimeRangeArgs(r *http.Request) (int64, int64, bool, error) {
	currTimestamp := time.Now().UnixNano()
	q, err := parseQueryFromRequest(r, currTimestamp)
	if err != nil {
		return 0, 0, false, err
	}

	minTimestamp, maxTimestamp := q.GetFilterTimeRange()

	// hasTimeFilter is true if the query itself contains a _time filter
	hasTimeFilter := (minTimestamp != math.MinInt64 || maxTimestamp != math.MaxInt64)

	if minTimestamp == math.MinInt64 {
		start, ok, err := getTimeNsec(r, "start")
		if err != nil {
			return 0, 0, false, err
		}
		if ok {
			minTimestamp = start
		}
	}
	if maxTimestamp == math.MaxInt64 {
		end, ok, err := getTimeNsec(r, "end")
		if err != nil {
			return 0, 0, false, err
		}
		if ok {
			maxTimestamp = end
		}
	}

	return minTimestamp, maxTimestamp, hasTimeFilter, nil
}

func parseQueryFromRequest(r *http.Request, timestamp int64) (*logstorage.Query, error) {
	qStr := r.FormValue("query")
	if qStr == "" {
		return nil, fmt.Errorf("`query` arg cannot be empty")
	}
	if len(qStr) > maxQueryLen.IntN() {
		return nil, fmt.Errorf("the `query` arg length cannot exceed -search.maxQueryLen=%d bytes; the current query length is %d bytes; query=%s", maxQueryLen.IntN(), len(qStr), qStr)
	}
	q, err := logstorage.ParseQueryAtTimestamp(qStr, timestamp)
	if err != nil {
		return nil, fmt.Errorf("cannot parse `query` arg [%s]: %w", qStr, err)
	}
	return q, nil
}

func timestampToRFC3339Nano(nsec int64) string {
	return time.Unix(0, nsec).UTC().Format(time.RFC3339Nano)
}

// ProcessFacetsRequest handles /select/logsql/facets request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-facets
func ProcessFacetsRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	limit, err := getPositiveInt(r, "limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	maxValuesPerField, err := getPositiveInt(r, "max_values_per_field")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	maxValueLen, err := getPositiveInt(r, "max_value_len")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	keepConstFields := httputil.GetBool(r, "keep_const_fields")

	ca.q.AddFacetsPipe(limit, maxValuesPerField, maxValueLen, keepConstFields)

	var mLock sync.Mutex
	m := make(map[string][]facetEntry)
	writeBlock := func(_ uint, db *logstorage.DataBlock) {
		rowsCount := db.RowsCount()
		if rowsCount == 0 {
			return
		}

		columns := db.GetColumns(false)
		if len(columns) != 3 {
			logger.Panicf("BUG: expecting 3 columns; got %d columns", len(columns))
		}

		fieldNames := columns[0].Values
		fieldValues := columns[1].Values
		hits := columns[2].Values

		for i := range fieldNames {
			fieldName := strings.Clone(fieldNames[i])
			fieldValue := strings.Clone(fieldValues[i])
			hitsStr := strings.Clone(hits[i])

			mLock.Lock()
			m[fieldName] = append(m[fieldName], facetEntry{
				value: fieldValue,
				hits:  hitsStr,
			})
			mLock.Unlock()
		}
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Execute the query
	startTime := time.Now()
	if err := vlstorage.RunQuery(qctx, writeBlock); err != nil {
		httpserver.Errorf(w, r, "cannot execute query [%s]: %s", ca.q, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response header
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write response
	WriteFacetsResponse(w, m)
}

type facetEntry struct {
	value string
	hits  string
}

// ProcessHitsRequest handles /select/logsql/hits request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats
func ProcessHitsRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Obtain step
	step, err := parseDuration(r, "step", "")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	if step <= 0 {
		httpserver.Errorf(w, r, "'step' must be bigger than zero")
		return
	}

	// Obtain offset
	offset, err := parseDuration(r, "offset", "0s")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Obtain field entries
	fields := r.Form["field"]

	// Obtain limit on the number of top fields entries.
	fieldsLimit, err := getPositiveInt(r, "fields_limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Add a pipe, which calculates hits over time with the given step and offset for the given fields.
	ca.q.AddCountByTimePipe(step, offset, fields)

	var mLock sync.Mutex
	m := make(map[string]*hitsSeries)
	writeBlock := func(_ uint, db *logstorage.DataBlock) {
		rowsCount := db.RowsCount()
		if rowsCount == 0 {
			return
		}

		columns := db.GetColumns(false)
		timestampValues := columns[0].Values
		hitsValues := columns[len(columns)-1].Values
		columns = columns[1 : len(columns)-1]

		bb := blockResultPool.Get()
		for i := range rowsCount {
			timestampNsec, ok := logstorage.TryParseTimestampRFC3339Nano(timestampValues[i])
			if !ok {
				logger.Panicf("BUG: cannot parse timestamp=%q", timestampValues[i])
			}
			hitsStr := strings.Clone(hitsValues[i])
			hits, err := strconv.ParseUint(hitsStr, 10, 64)
			if err != nil {
				logger.Panicf("BUG: cannot parse hitsStr=%q: %s", hitsStr, err)
			}

			bb.Reset()
			WriteFieldsForHits(bb, columns, i)

			mLock.Lock()
			hs, ok := m[string(bb.B)]
			if !ok {
				hs = &hitsSeries{}
				m[string(bb.B)] = hs
			}
			hs.timestamps = append(hs.timestamps, timestampNsec)
			hs.hits = append(hs.hits, hits)
			hs.hitsTotal += hits
			mLock.Unlock()
		}
		blockResultPool.Put(bb)
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Execute the query
	startTime := time.Now()
	if err := vlstorage.RunQuery(qctx, writeBlock); err != nil {
		httpserver.Errorf(w, r, "cannot execute query [%s]: %s", ca.q, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	m = getTopHitsSeries(m, fieldsLimit)
	addMissingZeroHits(m, ca.startAligned, ca.endAligned, step, offset)

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write response
	WriteHitsSeries(w, m)
}

func addMissingZeroHits(m map[string]*hitsSeries, start, end, step, offset int64) {
	if start == math.MinInt64 {
		start = math.MaxInt64
		for _, hs := range m {
			start = min(start, slices.Min(hs.timestamps))
		}
	}

	if end == math.MaxInt64 {
		end = math.MinInt64
		for _, hs := range m {
			end = max(end, slices.Max(hs.timestamps))
		}
	}

	start, end = alignStartEndToStep(start, end, step, offset)

	if start > end {
		// nothing to do
		return
	}

	for _, hs := range m {
		ts := start
		for ts <= end {
			if !slices.Contains(hs.timestamps, ts) {
				hs.timestamps = append(hs.timestamps, ts)
				hs.hits = append(hs.hits, 0)
			}

			if ts+step < ts {
				// stop on int64 overflow
				break
			}
			ts += step
		}
	}
}

var blockResultPool bytesutil.ByteBufferPool

func getTopHitsSeries(m map[string]*hitsSeries, fieldsLimit int) map[string]*hitsSeries {
	if fieldsLimit <= 0 || fieldsLimit >= len(m) {
		return m
	}

	type fieldsHits struct {
		fieldsStr string
		hs        *hitsSeries
	}
	a := make([]fieldsHits, 0, len(m))
	for fieldsStr, hs := range m {
		a = append(a, fieldsHits{
			fieldsStr: fieldsStr,
			hs:        hs,
		})
	}
	sort.Slice(a, func(i, j int) bool {
		return a[i].hs.hitsTotal > a[j].hs.hitsTotal
	})

	hitsOther := make(map[int64]uint64)
	for _, x := range a[fieldsLimit:] {
		for i, timestamp := range x.hs.timestamps {
			hitsOther[timestamp] += x.hs.hits[i]
		}
	}
	var hsOther hitsSeries
	for timestamp, hits := range hitsOther {
		hsOther.timestamps = append(hsOther.timestamps, timestamp)
		hsOther.hits = append(hsOther.hits, hits)
		hsOther.hitsTotal += hits
	}

	mNew := make(map[string]*hitsSeries, fieldsLimit+1)
	for _, x := range a[:fieldsLimit] {
		mNew[x.fieldsStr] = x.hs
	}
	mNew["{}"] = &hsOther

	return mNew
}

type hitsSeries struct {
	hitsTotal  uint64
	timestamps []int64
	hits       []uint64
}

func (hs *hitsSeries) sort() {
	sort.Sort(hs)
}

func (hs *hitsSeries) Len() int {
	return len(hs.timestamps)
}

func (hs *hitsSeries) Swap(i, j int) {
	hs.timestamps[i], hs.timestamps[j] = hs.timestamps[j], hs.timestamps[i]
	hs.hits[i], hs.hits[j] = hs.hits[j], hs.hits[i]
}

func (hs *hitsSeries) Less(i, j int) bool {
	return hs.timestamps[i] < hs.timestamps[j]
}

// ProcessFieldNamesRequest handles /select/logsql/field_names request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names
func ProcessFieldNamesRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Filter is used for filtering the returned field names by the given filter substring
	filter := r.FormValue("filter")

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Obtain field names for the given query
	startTime := time.Now()
	fieldNames, err := vlstorage.GetFieldNames(qctx, filter)
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain field names with filter=%q: %s", filter, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write results
	WriteValuesWithHitsJSON(w, fieldNames)
}

// ProcessFieldValuesRequest handles /select/logsql/field_values request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values
func ProcessFieldValuesRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Parse field query arg
	fieldName := r.FormValue("field")
	if fieldName == "" {
		httpserver.Errorf(w, r, "missing 'field' query arg")
		return
	}

	// Filter is used for filtering the returned field values by the given filter substring
	filter := r.FormValue("filter")

	// Parse limit query arg
	limit, err := getPositiveInt(r, "limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Obtain unique values for the given field
	startTime := time.Now()
	values, err := vlstorage.GetFieldValues(qctx, fieldName, filter, uint64(limit))
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain values for field %q with filter %q: %s", fieldName, filter, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write results
	WriteValuesWithHitsJSON(w, values)
}

// ProcessStreamFieldNamesRequest processes /select/logsql/stream_field_names request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names
func ProcessStreamFieldNamesRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Filter is used for filtering the returned field names by the given filter substring
	filter := r.FormValue("filter")

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Obtain stream field names for the given query
	startTime := time.Now()
	names, err := vlstorage.GetStreamFieldNames(qctx, filter)
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain stream field names with filter %q: %s", filter, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write results
	WriteValuesWithHitsJSON(w, names)
}

// ProcessStreamFieldValuesRequest processes /select/logsql/stream_field_values request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values
func ProcessStreamFieldValuesRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Parse field query arg
	fieldName := r.FormValue("field")
	if fieldName == "" {
		httpserver.Errorf(w, r, "missing 'field' query arg")
		return
	}

	// Filter is used for filtering the returned field values by the given filter substring
	filter := r.FormValue("filter")

	// Parse limit query arg
	limit, err := getPositiveInt(r, "limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Obtain stream field values for the given query and the given fieldName
	startTime := time.Now()
	values, err := vlstorage.GetStreamFieldValues(qctx, fieldName, filter, uint64(limit))
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain stream field values for field %q with filter %q: %s", fieldName, filter, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write results
	WriteValuesWithHitsJSON(w, values)
}

// ProcessStreamIDsRequest processes /select/logsql/stream_ids request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream_ids
func ProcessStreamIDsRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Parse limit query arg
	limit, err := getPositiveInt(r, "limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Obtain streamIDs for the given query
	startTime := time.Now()
	streamIDs, err := vlstorage.GetStreamIDs(qctx, uint64(limit))
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain stream_ids: %s", err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write results
	WriteValuesWithHitsJSON(w, streamIDs)
}

// ProcessStreamsRequest processes /select/logsql/streams request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-streams
func ProcessStreamsRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Parse limit query arg
	limit, err := getPositiveInt(r, "limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Obtain streams for the given query
	startTime := time.Now()
	streams, err := vlstorage.GetStreams(qctx, uint64(limit))
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain streams: %s", err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write results
	WriteValuesWithHitsJSON(w, streams)
}

// ProcessLiveTailRequest processes live tailing request to /select/logsq/tail
//
// See https://docs.victoriametrics.com/victorialogs/querying/#live-tailing
func ProcessLiveTailRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	liveTailRequests.Inc()
	defer liveTailRequests.Dec()

	ca, err := parseCommonArgsExt(r, true)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	if !ca.q.CanLiveTail() {
		httpserver.Errorf(w, r, "the query [%s] cannot be used in live tailing; "+
			"see https://docs.victoriametrics.com/victorialogs/querying/#live-tailing for details", ca.q)
		return
	}

	refreshInterval, err := parseDuration(r, "refresh_interval", "1s")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	if refreshInterval <= 0 {
		httpserver.Errorf(w, r, "'refresh_interval' must be bigger than zero")
		return
	}

	startOffset, err := parseDuration(r, "start_offset", "5s")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	offset, err := parseDuration(r, "offset", "5s")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	ctxWithCancel, cancel := context.WithCancel(ctx)
	needSortFields := !ca.q.IsFixedOutputFieldsOrder()
	tp := newTailProcessor(cancel, needSortFields)

	ticker := time.NewTicker(time.Duration(refreshInterval))
	defer ticker.Stop()

	end := time.Now().UnixNano() - offset
	start := end - startOffset
	doneCh := ctxWithCancel.Done()
	flusher, ok := w.(http.Flusher)
	if !ok {
		logger.Panicf("BUG: it is expected that http.ResponseWriter (%T) supports http.Flusher interface", w)
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	qctx := ca.newQueryContext(ctxWithCancel)
	defer ca.updatePerQueryStatsMetrics()

	isFirstQuery := true

	q := ca.q
	qOrig := q
	for {
		q = qOrig.CloneWithTimeFilter(end, start, end)
		qctxLocal := qctx.WithQuery(q)
		if err := vlstorage.RunQuery(qctxLocal, tp.writeBlock); err != nil {
			httpserver.Errorf(w, r, "cannot execute tail query [%s]: %s", q, err)
			return
		}
		resultRows, err := tp.getTailRows()
		if err != nil {
			httpserver.Errorf(w, r, "cannot get tail results for query [%q]: %s", q, err)
			return
		}
		if len(resultRows) > 0 {
			WriteJSONRows(w, resultRows)
			flusher.Flush()
		} else if isFirstQuery {
			// Send the success response headers after the first successful query, even if it has no results.
			flusher.Flush()
		}
		isFirstQuery = false

		select {
		case <-doneCh:
			return
		case <-ticker.C:
			start = end - tailOffsetNsecs
			end = time.Now().UnixNano() - offset
		}
	}
}

var liveTailRequests = metrics.NewCounter(`vl_live_tailing_requests`)

const tailOffsetNsecs = 5e9

// maxRowsPerTailQuery limits the log entries a single live tailing query may select, since they are held in memory before being sent.
const maxRowsPerTailQuery = 10_000

type logRow struct {
	timestamp int64
	fields    []logstorage.Field
}

func sortLogRows(rows []logRow) {
	sort.SliceStable(rows, func(i, j int) bool {
		return rows[i].timestamp < rows[j].timestamp
	})
}

type tailProcessor struct {
	cancel func()

	mu sync.Mutex

	needSortFields bool

	perStreamRows  map[string][]logRow
	lastTimestamps map[string]int64
	// lastRowHashes contains xxhash fingerprints of rows already emitted at lastTimestamps[streamID].
	// Used to dedup rows that share the boundary timestamp but differ in content.
	lastRowHashes map[string][]uint64

	// rowsCount is the number of rows selected by the current query
	rowsCount int

	err error
}

func newTailProcessor(cancel func(), needSortFields bool) *tailProcessor {
	return &tailProcessor{
		cancel: cancel,

		needSortFields: needSortFields,

		perStreamRows:  make(map[string][]logRow),
		lastTimestamps: make(map[string]int64),
		lastRowHashes:  make(map[string][]uint64),
	}
}

func (tp *tailProcessor) writeBlock(_ uint, db *logstorage.DataBlock) {
	if db.RowsCount() == 0 {
		return
	}

	tp.mu.Lock()
	defer tp.mu.Unlock()

	if tp.err != nil {
		return
	}

	// Make sure columns contain _time field, since it is needed for proper tail work.
	timestamps, ok := db.GetTimestamps(nil)
	if !ok {
		tp.err = fmt.Errorf("missing _time field")
		tp.cancel()
		return
	}

	tp.rowsCount += len(timestamps)
	if tp.rowsCount > maxRowsPerTailQuery {
		tp.err = fmt.Errorf("the query matches too many logs (%d+); add more specific filters to the query; "+
			"see https://docs.victoriametrics.com/victorialogs/querying/#live-tailing", maxRowsPerTailQuery)
		tp.cancel()
		return
	}

	// Copy block rows to tp.perStreamRows
	columns := db.GetColumns(tp.needSortFields)
	for i, timestamp := range timestamps {
		streamID := ""
		fields := make([]logstorage.Field, len(columns))
		for j, c := range columns {
			name := strings.Clone(c.Name)
			value := strings.Clone(c.Values[i])

			fields[j] = logstorage.Field{
				Name:  name,
				Value: value,
			}

			if name == "_stream_id" {
				streamID = value
			}
		}

		tp.perStreamRows[streamID] = append(tp.perStreamRows[streamID], logRow{
			timestamp: timestamp,
			fields:    fields,
		})
	}
}

// hashLogRow returns an xxhash fingerprint of row's non-empty fields,
// since empty values are equivalent to missing fields.
func hashLogRow(keyBuf []byte, row *logRow) (uint64, []byte) {
	keyBuf = keyBuf[:0]
	for _, f := range row.fields {
		if f.Value == "" {
			continue
		}
		keyBuf = encoding.MarshalBytes(keyBuf, bytesutil.ToUnsafeBytes(f.Name))
		keyBuf = encoding.MarshalBytes(keyBuf, bytesutil.ToUnsafeBytes(f.Value))
	}
	return xxhash.Sum64(keyBuf), keyBuf
}

func (tp *tailProcessor) getTailRows() ([][]logstorage.Field, error) {
	if tp.err != nil {
		return nil, tp.err
	}

	var resultRows []logRow
	var keyBuf []byte
	for streamID, rows := range tp.perStreamRows {
		sortLogRows(rows)

		lastTimestamp, ok := tp.lastTimestamps[streamID]
		lastHashes := tp.lastRowHashes[streamID]

		if ok {
			filtered := rows[:0]
			for i := range rows {
				row := &rows[i]
				// Ignore everything before the boundary timestamp
				if row.timestamp < lastTimestamp {
					continue
				}
				// Ignore rows with the same boundary timestamp, same content
				//
				// TODO: queries returning different fields for the same log on every run, such as `math` pipe with `now()` or `rand()`
				// and `join` pipe with changing subquery results, make these rows look new, so they are returned again.
				// This is ignored for now, since such queries are uncommon in live tailing.
				// Consider rejecting such queries if this becomes a problem in practice.
				if row.timestamp == lastTimestamp {
					var h uint64
					h, keyBuf = hashLogRow(keyBuf, row)
					if slices.Contains(lastHashes, h) {
						continue
					}
				}
				filtered = append(filtered, *row)
			}
			rows = filtered
		}

		if len(rows) == 0 {
			continue
		}

		resultRows = append(resultRows, rows...)

		newLastTS := rows[len(rows)-1].timestamp
		tp.lastTimestamps[streamID] = newLastTS

		// Reuse the existing hashes when the boundary timestamp does not advance,
		// so rows already emitted at this timestamp remain excluded. Otherwise start a new list.
		hashes := lastHashes
		if lastTimestamp != newLastTS {
			hashes = nil
		}
		for i := range rows {
			row := &rows[i]
			if row.timestamp == newLastTS {
				var h uint64
				h, keyBuf = hashLogRow(keyBuf, row)
				hashes = append(hashes, h)
			}
		}
		tp.lastRowHashes[streamID] = hashes
	}
	clear(tp.perStreamRows)
	tp.rowsCount = 0

	sortLogRows(resultRows)

	tailRows := make([][]logstorage.Field, len(resultRows))
	for i, row := range resultRows {
		tailRows[i] = row.fields
	}

	return tailRows, nil
}

// ProcessStatsQueryRangeRequest handles /select/logsql/stats_query_range request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats
func ProcessStatsQueryRangeRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		sendPrometheusError(w, r, err)
		return
	}

	// Obtain step
	step, err := parseDuration(r, "step", "")
	if err != nil {
		sendPrometheusError(w, r, err)
		return
	}
	if step <= 0 {
		err := fmt.Errorf("'step' must be bigger than zero")
		sendPrometheusError(w, r, err)
		return
	}

	// Obtain offset
	offset, err := parseDuration(r, "offset", "0s")
	if err != nil {
		sendPrometheusError(w, r, err)
		return
	}

	labelFields, err := ca.q.GetStatsLabelsAddGroupingByTime(step, offset)
	if err != nil {
		sendPrometheusError(w, r, err)
		return
	}

	m := make(map[string]*statsSeries)
	var mLock sync.Mutex

	addPoint := func(name string, columnIdx int, labels []logstorage.Field, p statsPoint) {
		dst := encoding.MarshalUint32(nil, uint32(columnIdx))
		dst = append(dst, name...)
		dst = logstorage.MarshalFieldsToJSON(dst, labels)
		key := string(dst)

		mLock.Lock()
		ss := m[key]
		if ss == nil {
			ss = &statsSeries{
				key:    key,
				Name:   name,
				Labels: labels,
			}
			m[key] = ss
		}
		ss.Points = append(ss.Points, p)
		mLock.Unlock()
	}

	writeBlock := func(_ uint, db *logstorage.DataBlock) {
		rowsCount := db.RowsCount()

		columns := db.GetColumns(false)
		clonedColumnNames := make([]string, len(columns))
		for i, c := range columns {
			clonedColumnNames[i] = strings.Clone(c.Name)
		}
		for i := range rowsCount {
			// Do not move q.GetTimestamp() outside writeBlock, since ts
			// must be initialized to query timestamp for every processed log row.
			// See https://github.com/VictoriaMetrics/VictoriaMetrics/issues/8312
			ts := ca.q.GetTimestamp()
			labels := make([]logstorage.Field, 0, len(labelFields))
			for j, c := range columns {
				if c.Name == "_time" {
					nsec, ok := logstorage.TryParseTimestampRFC3339Nano(c.Values[i])
					if ok {
						ts = nsec
						continue
					}
				}
				if slices.Contains(labelFields, c.Name) {
					labels = append(labels, logstorage.Field{
						Name:  clonedColumnNames[j],
						Value: strings.Clone(c.Values[i]),
					})
				}
			}

			columnIdx := 0
			for j, c := range columns {
				if slices.Contains(labelFields, c.Name) {
					continue
				}

				v := strings.Clone(c.Values[i])
				if v == "[]" || strings.HasPrefix(v, `[{"vmrange":"`) {
					// Special case - the value is the result of histogram() stats function.
					// See https://docs.victoriametrics.com/victorialogs/logsql/#histogram-stats .
					// Convert it to values for individual buckets.
					var buckets []histogramBucket
					if err := json.Unmarshal([]byte(v), &buckets); err == nil {
						name := clonedColumnNames[j] + "_bucket"
						for _, bucket := range buckets {
							bucketLabels := make([]logstorage.Field, 0, len(labels)+1)
							bucketLabels = append(bucketLabels, labels...)
							bucketLabels = append(bucketLabels, logstorage.Field{
								Name:  "vmrange",
								Value: bucket.VMRange,
							})
							p := statsPoint{
								Timestamp: ts,
								Value:     strconv.FormatUint(bucket.Hits, 10),
							}
							addPoint(name, columnIdx, bucketLabels, p)
						}
						columnIdx++

						continue
					}
				}

				p := statsPoint{
					Timestamp: ts,
					Value:     v,
				}
				addPoint(clonedColumnNames[j], columnIdx, labels, p)
				columnIdx++
			}
		}
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Execute the request.
	startTime := time.Now()
	if err := vlstorage.RunQuery(qctx, writeBlock); err != nil {
		err = fmt.Errorf("cannot execute query [%s]: %w", ca.q, err)
		sendPrometheusError(w, r, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Sort the collected stats by _time
	rows := make([]*statsSeries, 0, len(m))
	for _, ss := range m {
		points := ss.Points
		sort.Slice(points, func(i, j int) bool {
			return points[i].Timestamp < points[j].Timestamp
		})
		rows = append(rows, ss)
	}
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].key < rows[j].key
	})

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write response
	WriteStatsQueryRangeResponse(w, rows)
}

type statsSeries struct {
	key string

	Name   string
	Labels []logstorage.Field
	Points []statsPoint
}

type statsPoint struct {
	Timestamp int64
	Value     string
}

// ProcessStatsQueryRequest handles /select/logsql/stats_query request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats
func ProcessStatsQueryRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		sendPrometheusError(w, r, err)
		return
	}

	labelFields, err := ca.q.GetStatsLabels()
	if err != nil {
		sendPrometheusError(w, r, err)
		return
	}

	var rows []statsRow
	var rowsLock sync.Mutex

	timestamp := ca.q.GetTimestamp()
	writeBlock := func(_ uint, db *logstorage.DataBlock) {
		rowsCount := db.RowsCount()

		columns := db.GetColumns(false)
		clonedColumnNames := make([]string, len(columns))
		for i, c := range columns {
			clonedColumnNames[i] = strings.Clone(c.Name)
		}
		for i := range rowsCount {
			labels := make([]logstorage.Field, 0, len(labelFields))
			for j, c := range columns {
				if slices.Contains(labelFields, c.Name) {
					labels = append(labels, logstorage.Field{
						Name:  clonedColumnNames[j],
						Value: strings.Clone(c.Values[i]),
					})
				}
			}

			for j, c := range columns {
				if slices.Contains(labelFields, c.Name) {
					continue
				}

				v := strings.Clone(c.Values[i])
				if v == "[]" || strings.HasPrefix(v, `[{"vmrange":"`) {
					// Special case - the value is the result of histogram() stats function.
					// See https://docs.victoriametrics.com/victorialogs/logsql/#histogram-stats .
					// Convert it to values for individual buckets.
					var buckets []histogramBucket
					if err := json.Unmarshal([]byte(v), &buckets); err == nil {
						name := clonedColumnNames[j] + "_bucket"
						bucketRows := make([]statsRow, 0, len(buckets))
						for _, bucket := range buckets {
							bucketLabels := make([]logstorage.Field, 0, len(labels)+1)
							bucketLabels = append(bucketLabels, labels...)
							bucketLabels = append(bucketLabels, logstorage.Field{
								Name:  "vmrange",
								Value: bucket.VMRange,
							})
							bucketRows = append(bucketRows, statsRow{
								Name:      name,
								Labels:    bucketLabels,
								Timestamp: timestamp,
								Value:     strconv.FormatUint(bucket.Hits, 10),
							})
						}
						rowsLock.Lock()
						rows = append(rows, bucketRows...)
						rowsLock.Unlock()

						continue
					}
				}

				r := statsRow{
					Name:      clonedColumnNames[j],
					Labels:    labels,
					Timestamp: timestamp,
					Value:     v,
				}

				rowsLock.Lock()
				rows = append(rows, r)
				rowsLock.Unlock()
			}
		}
	}

	qctx := ca.newQueryContext(ctx)
	defer ca.updatePerQueryStatsMetrics()

	// Execute the query
	startTime := time.Now()
	if err := vlstorage.RunQuery(qctx, writeBlock); err != nil {
		err = fmt.Errorf("cannot execute query [%s]: %w", ca.q, err)
		sendPrometheusError(w, r, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// Write response headers
	h := w.Header()

	h.Set("Content-Type", "application/json")
	ca.writeResponseHeaders(h, qctx, startTime)

	// Write response
	WriteStatsQueryResponse(w, rows)
}

type statsRow struct {
	Name      string
	Labels    []logstorage.Field
	Timestamp int64
	Value     string
}

type histogramBucket struct {
	VMRange string `json:"vmrange"`
	Hits    uint64 `json:"hits"`
}

// ProcessQueryRequest handles /select/logsql/query request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-logs
func ProcessQueryRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	ca, err := parseCommonArgs(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Parse offset query arg
	offset, err := getPositiveInt(r, "offset")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	// Parse limit query arg
	limit, err := getPositiveInt(r, "limit")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	format := r.FormValue("format")
	if format != "" && format != "csv" {
		httpserver.Errorf(w, r, "unexpected format=%q; expecting 'csv' or ''", format)
		return
	}

	sortDirection := r.FormValue("sort_direction")
	if sortDirection != "" {
		if limit == 0 {
			httpserver.Errorf(w, r, "sort_direction query arg can be used only together with limit query arg")
			return
		}
		if sortDirection != "asc" && sortDirection != "desc" {
			httpserver.Errorf(w, r, "unexpected sort_direction=%q; expecting 'asc', 'desc' or ''", sortDirection)
			return
		}
	}
	isDesc := sortDirection != "asc"

	if limit > 0 {
		// Add '| sort by (_time) <sort_direction> | offset <offset> | limit <limit>' to the end of the query.
		// This pattern is automatically optimized during query execution - see https://github.com/VictoriaMetrics/VictoriaLogs/issues/96 .
		if ca.q.CanReturnTimeSortedNResults() {
			ca.q.AddPipeSortByTime(isDesc)
		}
		ca.q.AddPipeOffsetLimit(uint64(offset), uint64(limit))
	}
	defer ca.updatePerQueryStatsMetrics()

	qctx := ca.newQueryContext(ctx)

	startTime := time.Now()
	var csvHeader []byte
	sw := &syncWriter{
		w: w,
	}
	writeResponseHeadersOnce := sync.OnceFunc(func() {
		// Write response headers
		h := w.Header()

		if format == "csv" {
			h.Set("Content-Type", "text/csv")
		} else {
			h.Set("Content-Type", "application/stream+json")
		}
		ca.writeResponseHeaders(h, qctx, startTime)

		if format == "csv" {
			_, _ = sw.Write(csvHeader)
		}
	})

	if format == "csv" {
		fields, ok := ca.q.GetFixedFields()
		if !ok {
			// Slow path - detect the fields by scanning the logs for the given query.
			qctx := ca.newQueryContext(ctx)
			fieldNames, err := vlstorage.GetFieldNames(qctx, "")
			if err != nil {
				httpserver.Errorf(w, r, "cannot obtain field names for returning query results in csv format: %s", err)
				return
			}
			if ctx.Err() != nil {
				// The query is interrupted. The caller returns the error to the client.
				return
			}
			if len(fieldNames) == 0 {
				writeResponseHeadersOnce()
				return
			}
			// The field names query must not mark the main query as complete before it is executed.
			// Keep Partial and Unknown, since the CSV columns may miss fields in this case.
			if ca.qs.GetQueryCompleteness() == logstorage.QueryCompletenessComplete {
				ca.qs.QueryCompleteness = logstorage.QueryCompletenessNotSet
			}
			fields = make([]string, len(fieldNames))
			for i, fieldName := range fieldNames {
				fields[i] = fieldName.Value
			}
			sort.Strings(fields)
			ca.q.AddPipeFields(fields)
		}
		csvHeader = appendCSVLine(nil, fields)
	}

	var bwShards atomicutil.Slice[bytesutil.ByteBuffer]
	defer func() {
		shards := bwShards.All()
		for _, shard := range shards {
			if len(shard.B) > 0 {
				_, _ = sw.Write(shard.B)
			}
		}
	}()

	var appendRow func(dst []byte, columns []logstorage.BlockColumn, rowIdx int) []byte

	needSortFields := !ca.q.IsFixedOutputFieldsOrder()
	if format == "csv" {
		if needSortFields {
			logger.Panicf("BUG: needSortFields must be false for format=csv")
		}
		appendRow = appendCSVRow
	} else {
		appendRow = appendJSONRow
	}

	writeBlock := func(workerID uint, db *logstorage.DataBlock) {
		writeResponseHeadersOnce()
		rowsCount := db.RowsCount()
		if rowsCount == 0 {
			return
		}

		columns := db.GetColumns(needSortFields)

		bw := bwShards.Get(workerID)
		for i := range rowsCount {
			bw.B = appendRow(bw.B, columns, i)
			if len(bw.B) > 16*1024 {
				_, _ = sw.Write(bw.B)
				bw.B = bw.B[:0]
			}
		}
	}

	// Execute the query
	if err := vlstorage.RunQuery(qctx, writeBlock); err != nil {
		httpserver.Errorf(w, r, "cannot execute query [%s]: %s", ca.q, err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	// This call is needed for the case when the response didn't return any results.
	writeResponseHeadersOnce()
}

func appendCSVRow(dst []byte, columns []logstorage.BlockColumn, rowIdx int) []byte {
	for i := range columns {
		v := columns[i].Values[rowIdx]
		dst = appendCSVField(dst, v)
		if i+1 < len(columns) {
			dst = append(dst, ',')
		}
	}
	dst = append(dst, '\n')
	return dst
}

func appendJSONRow(dst []byte, columns []logstorage.BlockColumn, rowIdx int) []byte {
	dstLen := len(dst)
	dst = append(dst, '{')
	for i := range columns {
		c := &columns[i]

		name := c.Name
		value := c.Values[rowIdx]
		if value == "" {
			// skip empty fields, since they equal to non-existing fields
			// according to VictoriaLogs data model.
			// See https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields
			continue
		}

		dst = quicktemplate.AppendJSONString(dst, name, true)
		dst = append(dst, ':')
		dst = quicktemplate.AppendJSONString(dst, value, true)
		dst = append(dst, ',')
	}
	if len(dst)-dstLen == 1 {
		// skip empty row.
		return dst[:dstLen]
	}

	// Replace the trailing comma with closing braces
	dst = append(dst[:len(dst)-1], "}\n"...)
	return dst
}

// ProcessTenantIDsRequest processes /select/tenant_ids request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-tenants
func ProcessTenantIDsRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	accountID := r.Header.Get("AccountID")
	if accountID != "" {
		// Security measure - prevent from requesting tenant_ids for requests with the already specified tenant.
		// This allows enforcing the needed tenants at vmauth side, so they won't have access to /select/tenant_ids endpoint.
		// See https://docs.victoriametrics.com/victoriametrics/vmauth/#modifying-http-headers
		err := &httpserver.ErrorWithStatusCode{
			Err:        fmt.Errorf("the /select/tenant_ids endpoint cannot be requested with non-empty AccountID=%q header", accountID),
			StatusCode: http.StatusForbidden,
		}
		httpserver.Errorf(w, r, "%s", err)
		return
	}

	start, okStart, err := getTimeNsec(r, "start")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	end, okEnd, err := getTimeNsec(r, "end")
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return
	}
	if !okStart {
		start = math.MinInt64
	}
	if !okEnd {
		end = math.MaxInt64
	} else {
		// Treat HTTP 'end' query arg as exclusive: [start, end)
		// Convert to inclusive bound for internal filter by subtracting 1ns.
		if end != math.MinInt64 {
			end--
		}
	}

	if start > end {
		httpserver.Errorf(w, r, "'start=%d' must be smaller than 'end=%d'", start, end)
		return
	}

	tenantIDs, err := vlstorage.GetTenantIDs(ctx, start, end)
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain tenantIDs: %s", err)
		return
	}
	if ctx.Err() != nil {
		// The query is interrupted. The caller returns the error to the client.
		return
	}

	data, err := json.Marshal(tenantIDs)
	if err != nil {
		httpserver.Errorf(w, r, "cannot marshal tenantIDs to JSON: %s", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if _, err := w.Write(data); err != nil {
		httpserver.Errorf(w, r, "cannot send response to the client: %s", err)
		return
	}
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (sw *syncWriter) Write(p []byte) (int, error) {
	sw.mu.Lock()
	n, err := sw.w.Write(p)
	sw.mu.Unlock()
	return n, err
}

type commonArgs struct {
	// The parsed query. It includes optional extra_filters, extra_stream_filters and (start, end) time range filter.
	q *logstorage.Query

	// tenantIDs is the list of tenantIDs to query.
	tenantIDs []logstorage.TenantID

	// Whether to allow partial response when some of vlstorage nodes are unavailable for querying.
	// This option makes sense only for cluster setup when vlselect queries vlstorage nodes.
	allowPartialResponse bool

	// Optional fields and field prefixes to hide during query execution.
	hiddenFieldsFilters []string

	// qs contains query execution statistics.
	qs logstorage.QueryStats

	// startAligned is the start of the selected time range aligned to the given step.
	startAligned int64

	// endAligned is the aligned end of the selected time range aligned to the given step.
	endAligned int64
}

func (ca *commonArgs) newQueryContext(ctx context.Context) *logstorage.QueryContext {
	return logstorage.NewQueryContext(ctx, &ca.qs, ca.tenantIDs, ca.q, ca.allowPartialResponse, ca.hiddenFieldsFilters)
}

func (ca *commonArgs) updatePerQueryStatsMetrics() {
	vlstorage.UpdatePerQueryStatsMetrics(&ca.qs)
}

func parseCommonArgs(r *http.Request) (*commonArgs, error) {
	return parseCommonArgsExt(r, false)
}

// parseCommonArgsExt parses commonArgs from r.
//
// If skipMaxQueryTimeRangeCheck is set, then the query time range isn't limited by -search.maxQueryTimeRange.
// This is used by live tailing, since it processes only newly ingested logs
// and doesn't scan historical data even if the query contains a wide time filter.
func parseCommonArgsExt(r *http.Request, skipMaxQueryTimeRangeCheck bool) (*commonArgs, error) {
	// Extract tenantID
	tenantID, err := logstorage.GetTenantIDFromRequest(r)
	if err != nil {
		return nil, fmt.Errorf("cannot obtain tenantID: %w", err)
	}
	tenantIDs := []logstorage.TenantID{tenantID}

	// Parse optional start and end args
	start, startOK, err := getTimeNsec(r, "start")
	if err != nil {
		return nil, err
	}
	end, endOK, err := getTimeNsec(r, "end")
	if err != nil {
		return nil, err
	}
	if endOK {
		// Treat HTTP 'end' query arg as exclusive: [start, end)
		// Convert to inclusive bound for internal filter by subtracting 1ns.
		if end != math.MinInt64 {
			end--
		}
	}

	// Parse optional time arg
	timestamp, timeOK, err := getTimeNsec(r, "time")
	if err != nil {
		return nil, err
	}

	if !timeOK {
		// If time arg is missing, then evaluate query either at the end timestamp (if it is set)
		// or at the current timestamp (if end query arg isn't set)
		if endOK {
			timestamp = end
		} else {
			timestamp = time.Now().UnixNano()
		}
	}

	// Parse query
	q, err := parseQueryFromRequest(r, timestamp)
	if err != nil {
		return nil, err
	}

	// Parse ignore_pipes arg
	ignorePipes := false
	if err := getBoolFromRequest(&ignorePipes, r, "ignore_pipes"); err != nil {
		return nil, err
	}
	if ignorePipes {
		q.DropAllPipes()
	}

	if startOK || endOK {
		// Add _time:[start, end] filter if start or end args were set.
		if !startOK {
			start = math.MinInt64
		}
		if !endOK {
			end = math.MaxInt64
		}

		if stepStr := r.FormValue("step"); stepStr != "" {
			if step, ok := logstorage.TryParseDuration(stepStr); ok {
				offset := int64(0)
				if offsetStr := r.FormValue("offset"); offsetStr != "" {
					nsecs, ok := logstorage.TryParseDuration(offsetStr)
					if ok {
						offset = nsecs
					}
				}
				start, end = alignStartEndToStep(start, end, step, offset)
			}
		}

		q.AddTimeFilter(start, end)
	}

	// Initialize startAligned and endAligned
	startAligned := int64(math.MinInt64)
	if startOK {
		startAligned = start
	}
	endAligned := int64(math.MaxInt64)
	if endOK {
		endAligned = end
	}

	// Parse optional extra_filters
	for _, extraFiltersStr := range r.Form["extra_filters"] {
		extraFilters, err := parseExtraFilters(extraFiltersStr)
		if err != nil {
			return nil, err
		}
		q.AddExtraFilters(extraFilters)
	}

	// Parse optional extra_stream_filters
	for _, extraStreamFiltersStr := range r.Form["extra_stream_filters"] {
		extraStreamFilters, err := parseExtraStreamFilters(extraStreamFiltersStr)
		if err != nil {
			return nil, err
		}
		q.AddExtraFilters(extraStreamFilters)
	}

	if maxRange := maxQueryTimeRange.Duration(); maxRange > 0 && !skipMaxQueryTimeRangeCheck {
		start, end := q.GetFilterTimeRange()
		if end > start {
			queryTimeRange := end - start
			if queryTimeRange < 0 || queryTimeRange > maxRange.Nanoseconds() {
				return nil, fmt.Errorf("too big time range selected: [%s, %s]; it cannot exceed -search.maxQueryTimeRange=%s; "+
					"see https://docs.victoriametrics.com/victorialogs/querying/#resource-usage-limits",
					timestampToString(start), timestampToString(end), maxRange)
			}
		}
	}

	allowPartialResponse := *allowPartialResponseFlag
	if err := getBoolFromRequest(&allowPartialResponse, r, "allow_partial_response"); err != nil {
		return nil, err
	}

	hiddenFieldsFilters, err := getStringSliceFromRequest(r, "hidden_fields_filters")
	if err != nil {
		return nil, err
	}

	ca := &commonArgs{
		q:         q,
		tenantIDs: tenantIDs,

		allowPartialResponse: allowPartialResponse,
		hiddenFieldsFilters:  hiddenFieldsFilters,

		startAligned: startAligned,
		endAligned:   endAligned,
	}
	return ca, nil
}

func alignStartEndToStep(start, end, step, offset int64) (int64, int64) {
	if step <= 0 {
		return start, end
	}

	start = logstorage.SubInt64NoOverflow(start, -offset)
	if start >= 0 {
		start -= start % step
	} else {
		d := step + start%step
		start = logstorage.SubInt64NoOverflow(start, d)
	}
	start = logstorage.SubInt64NoOverflow(start, offset)

	end = logstorage.SubInt64NoOverflow(end, -offset)
	if end <= 0 {
		end -= end % step
	} else {
		d := step - end%step
		end = logstorage.SubInt64NoOverflow(end, -d)
	}
	end = logstorage.SubInt64NoOverflow(end, offset)

	if end > math.MinInt64 {
		end--
	}

	return start, end
}

func timestampToString(nsecs int64) string {
	t := time.Unix(nsecs/1e9, nsecs%1e9).UTC()
	return t.Format(time.RFC3339Nano)
}

func getTimeNsec(r *http.Request, argName string) (int64, bool, error) {
	s := r.FormValue(argName)
	if s == "" {
		return 0, false, nil
	}
	currentTimestamp := time.Now().UnixNano()
	nsecs, err := timeutil.ParseTimeAt(s, currentTimestamp)
	if err != nil {
		return 0, false, fmt.Errorf("cannot parse %s=%s: %w", argName, s, err)
	}
	return nsecs, true, nil
}

func parseExtraFilters(s string) (*logstorage.Filter, error) {
	if s == "" {
		return nil, nil
	}
	if len(s) > maxQueryLen.IntN() {
		return nil, fmt.Errorf("the `extra_filters` arg length cannot exceed -search.maxQueryLen=%d bytes; the current length is %d bytes", maxQueryLen.IntN(), len(s))
	}
	if !strings.HasPrefix(s, `{"`) {
		return logstorage.ParseFilter(s)
	}

	// Extra filters in the form {"field":"value",...}.
	kvs, err := parseExtraFiltersJSON(s)
	if err != nil {
		return nil, err
	}

	filters := make([]string, len(kvs))
	for i, kv := range kvs {
		if len(kv.values) == 1 {
			filters[i] = fmt.Sprintf("%q:=%q", kv.key, kv.values[0])
		} else {
			orValues := make([]string, len(kv.values))
			for j, v := range kv.values {
				orValues[j] = fmt.Sprintf("%q", v)
			}
			filters[i] = fmt.Sprintf("%q:in(%s)", kv.key, strings.Join(orValues, ","))
		}
	}
	s = strings.Join(filters, " ")
	return logstorage.ParseFilter(s)
}

func parseExtraStreamFilters(s string) (*logstorage.Filter, error) {
	if s == "" {
		return nil, nil
	}
	if len(s) > maxQueryLen.IntN() {
		return nil, fmt.Errorf("the `extra_stream_filters` arg length cannot exceed -search.maxQueryLen=%d bytes; the current length is %d bytes", maxQueryLen.IntN(), len(s))
	}
	if !strings.HasPrefix(s, `{"`) {
		return logstorage.ParseFilter(s)
	}

	// Extra stream filters in the form {"field":"value",...}.
	kvs, err := parseExtraFiltersJSON(s)
	if err != nil {
		return nil, err
	}

	filters := make([]string, len(kvs))
	for i, kv := range kvs {
		if len(kv.values) == 1 {
			filters[i] = fmt.Sprintf("%q=%q", kv.key, kv.values[0])
		} else {
			orValues := make([]string, len(kv.values))
			for j, v := range kv.values {
				orValues[j] = regexp.QuoteMeta(v)
			}
			filters[i] = fmt.Sprintf("%q=~%q", kv.key, strings.Join(orValues, "|"))
		}
	}
	s = "{" + strings.Join(filters, ",") + "}"
	return logstorage.ParseFilter(s)
}

type extraFilter struct {
	key    string
	values []string
}

func parseExtraFiltersJSON(s string) ([]extraFilter, error) {
	v, err := fastjson.Parse(s)
	if err != nil {
		return nil, err
	}
	o := v.GetObject()

	var errOuter error
	var filters []extraFilter
	o.Visit(func(k []byte, v *fastjson.Value) {
		if errOuter != nil {
			return
		}
		switch v.Type() {
		case fastjson.TypeString:
			filters = append(filters, extraFilter{
				key:    string(k),
				values: []string{string(v.GetStringBytes())},
			})
		case fastjson.TypeArray:
			a := v.GetArray()
			if len(a) == 0 {
				return
			}
			orValues := make([]string, len(a))
			for i, av := range a {
				ov, err := av.StringBytes()
				if err != nil {
					errOuter = fmt.Errorf("cannot obtain string item at the array for key %q; item: %s", k, av)
					return
				}
				orValues[i] = string(ov)
			}
			filters = append(filters, extraFilter{
				key:    string(k),
				values: orValues,
			})
		default:
			errOuter = fmt.Errorf("unexpected type of value for key %q: %s; value: %s", k, v.Type(), v)
		}
	})
	if errOuter != nil {
		return nil, errOuter
	}
	return filters, nil
}

func getPositiveInt(r *http.Request, argName string) (int, error) {
	n, err := httputil.GetInt(r, argName)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, fmt.Errorf("%q cannot be smaller than 0; got %d", argName, n)
	}
	return n, nil
}

func getBoolFromRequest(dst *bool, r *http.Request, argName string) error {
	s := r.FormValue(argName)
	if s == "" {
		return nil
	}
	b, err := strconv.ParseBool(s)
	if err != nil {
		return fmt.Errorf("cannot parse %s=%q as bool: %w", argName, s, err)
	}
	*dst = b
	return nil
}

// getStringSliceFromRequest returns the combined values for all the argName args from r.
func getStringSliceFromRequest(r *http.Request, argName string) ([]string, error) {
	var result []string
	for _, s := range r.Form[argName] {
		a, err := parseStringSlice(argName, s)
		if err != nil {
			return nil, err
		}
		result = append(result, a...)
	}
	return result, nil
}

func parseStringSlice(argName, s string) ([]string, error) {
	if s == "" {
		return nil, nil
	}

	if strings.HasPrefix(s, "[") {
		// Parse as a JSON array of strings.
		var a []string
		if err := json.Unmarshal([]byte(s), &a); err != nil {
			return nil, fmt.Errorf("cannot unmarshal JSON array from %s=%q: %w", argName, s, err)
		}
		return a, nil
	}

	// Parse as a comma-separated list of strings
	a := strings.Split(s, ",")
	return a, nil
}

func (ca *commonArgs) writeResponseHeaders(h http.Header, qctx *logstorage.QueryContext, startTime time.Time) {
	// Write request duration
	accessControlExposeHeaders := []string{"VL-Request-Duration-Seconds", "VL-Partial-Response"}
	h.Set("VL-Request-Duration-Seconds", fmt.Sprintf("%.3f", time.Since(startTime).Seconds()))

	if len(ca.tenantIDs) == 1 {
		// Write the used AccountID and ProjectID, so the client could show them properly.
		accessControlExposeHeaders = append(accessControlExposeHeaders, "AccountID", "ProjectID")
		tenantID := ca.tenantIDs[0]
		h.Set("AccountID", fmt.Sprintf("%d", tenantID.AccountID))
		h.Set("ProjectID", fmt.Sprintf("%d", tenantID.ProjectID))
	}

	qc := qctx.QueryStats.GetQueryCompleteness()
	if !qctx.AllowPartialResponse {
		// The response cannot be partial if partial responses are disabled, since the query fails when some vlstorage node is unavailable.
		qc = logstorage.QueryCompletenessComplete
	}
	h.Set("VL-Partial-Response", getPartialResponseHeaderValue(qc))

	for i, v := range accessControlExposeHeaders {
		accessControlExposeHeaders[i] = http.CanonicalHeaderKey(v)
	}
	h.Set("Access-Control-Expose-Headers", strings.Join(accessControlExposeHeaders, ", "))
}

func getPartialResponseHeaderValue(qc logstorage.QueryCompleteness) string {
	switch qc {
	case logstorage.QueryCompletenessPartial:
		return "true"
	case logstorage.QueryCompletenessNotSet, logstorage.QueryCompletenessUnknown:
		// NotSet means the response headers are written before the query is complete (e.g. for streaming queries).
		return "unknown"
	case logstorage.QueryCompletenessComplete:
		return "false"
	default:
		panic(fmt.Errorf("BUG: unexpected QueryCompleteness value %d", qc))
	}
}

func parseDuration(r *http.Request, argName, defaultValue string) (int64, error) {
	s := r.FormValue(argName)
	if s == "" {
		s = defaultValue
	}
	nsecs, ok := logstorage.TryParseDuration(s)
	if !ok {
		return 0, fmt.Errorf("cannot parse duration from the arg '%s=%s'", argName, s)
	}
	return nsecs, nil
}

// sendPrometheusError logs err and sends it to w in Prometheus querying API response format.
func sendPrometheusError(w http.ResponseWriter, r *http.Request, err error) {
	httpserver.LogHTTPError(r, err.Error())
	httpserver.SendPrometheusError(w, r, err)
}
