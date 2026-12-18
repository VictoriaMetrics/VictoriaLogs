package vlselect

import (
	"context"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/buildinfo"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/cgroup"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/flagutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httpserver"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/vmalertproxy"
	"github.com/VictoriaMetrics/metrics"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlselect/internalselect"
	"github.com/VictoriaMetrics/VictoriaLogs/app/vlselect/logsql"
	"github.com/VictoriaMetrics/VictoriaLogs/app/vlstorage"
	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

var (
	maxConcurrentRequests = flagutil.NewIntWithDynamicDefault("search.maxConcurrentRequests", getDefaultMaxConcurrentRequests(), "2x CPU cores when there are 4 or fewer; otherwise CPU cores, capped at 16", "The maximum number of concurrent search requests. "+
		"It shouldn't be high, since a single request can saturate all the CPU cores, while many concurrently executed requests may require high amounts of memory. "+
		"See also -search.maxQueueDuration")
	maxQueueDuration = flag.Duration("search.maxQueueDuration", 10*time.Second, "The maximum time the search request waits for execution when -search.maxConcurrentRequests "+
		"limit is reached; see also -search.maxQueryDuration")
	maxQueryDuration = flag.Duration("search.maxQueryDuration", time.Second*30, "The maximum duration for query execution. It can be overridden to a smaller value on a per-query basis via 'timeout' query arg")

	disableSelect         = flag.Bool("select.disable", false, "Whether to disable all the HTTP endpoints for querying such as /select/* and /internal/rpc/select/*. Useful for dedicated vlinsert nodes. See also -internalselect.disable. See https://docs.victoriametrics.com/victorialogs/cluster/#security")
	disableInternalSelect = flag.Bool("internalselect.disable", false, "Whether to disable /internal/rpc/select/* HTTP endpoints. See also -select.disable. See https://docs.victoriametrics.com/victorialogs/cluster/#security")

	enableDelete         = flag.Bool("delete.enable", false, "Whether to enable /delete/* HTTP endpoints; see https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs")
	enableInternalDelete = flag.Bool("internaldelete.enable", false, "Whether to enable /internal/rpc/delete/* HTTP endpoints, which are used by vlselect for deleting logs "+
		"via delete API at vlstorage nodes; see https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs")
	deleteAuthKey = flagutil.NewPassword("deleteAuthKey", "authKey, which must be passed in query string to /delete/* . It overrides -httpAuth.* . "+
		"See https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs")
	logSlowQueryDuration = flag.Duration("search.logSlowQueryDuration", 5*time.Second,
		"Log queries with execution time exceeding this value. Zero disables slow query logging")
	vmalertProxyURL = flag.String("vmalert.proxyURL", "", "Optional URL for proxying requests to vmalert; see https://docs.victoriametrics.com/victorialogs/#vmalert")

	tenantAliases = flagutil.NewArrayString("tenantAliases", "Optional list of accountID:projectID=alias entries with human-readable names for the given tenants. "+
		"The aliases are returned by the /select/tenant_aliases endpoint and are intended for displaying tenant names at VictoriaLogs web UI. "+
		"For example, -tenantAliases='0:0=k8s,0:1=nginx-access'. The aliases do not affect the way tenants are queried; "+
		"see https://docs.victoriametrics.com/victorialogs/querying/#querying-tenant-aliases")
)

// InitSecretFlags registers secret flags defined under `vlselect` pkg.
//
// It must be called after flag.Parse and before any logging by main function of an application (e.g. victoria-logs, vlagent).
func InitSecretFlags() {
	flagutil.RegisterSecretFlag("vmalert.proxyURL")
}

func getDefaultMaxConcurrentRequests() int {
	n := cgroup.AvailableCPUs()
	if n <= 4 {
		n *= 2
	}
	if n > 16 {
		// A single request can saturate all the CPU cores, so there is no sense
		// in allowing higher number of concurrent requests - they will just contend
		// for unavailable CPU time.
		n = 16
	}
	return n
}

// Init initializes vlselect
func Init() {
	// Verify -tenantAliases at startup instead of failing at the first request to /select/tenant_aliases.
	_ = getTenantAliases()

	concurrencyLimitCh = make(chan struct{}, *maxConcurrentRequests)

	vmalertproxy.Init(*vmalertProxyURL)

	internalselect.Init(*logSlowQueryDuration)

	queryMemoryMetrics = metrics.NewSet()
	queryMemoryMetrics.RegisterMetricsWriter(writeQueryMemoryMetrics)
	metrics.RegisterSet(queryMemoryMetrics)
}

// Stop stops vlselect
func Stop() {
	metrics.UnregisterSet(queryMemoryMetrics, true)
	queryMemoryMetrics = nil

	internalselect.Stop()

	concurrencyLimitCh = nil
}

var concurrencyLimitCh chan struct{}

var (
	concurrencyLimitReached = metrics.NewCounter(`vl_concurrent_select_limit_reached_total`)
	concurrencyLimitTimeout = metrics.NewCounter(`vl_concurrent_select_limit_timeout_total`)

	_ = metrics.NewGauge(`vl_concurrent_select_capacity`, func() float64 {
		return float64(cap(concurrencyLimitCh))
	})
	_ = metrics.NewGauge(`vl_concurrent_select_current`, func() float64 {
		return float64(len(concurrencyLimitCh))
	})
)

var queryMemoryMetrics *metrics.Set

func writeQueryMemoryMetrics(w io.Writer) {
	var s logstorage.QueryMemoryStats
	logstorage.UpdateQueryMemoryStats(&s)

	metrics.WriteGaugeUint64(w, `vl_query_memory_limit_bytes`, s.MaxSize)
	metrics.WriteGaugeUint64(w, `vl_query_memory_usage_bytes`, s.Usage)
	metrics.WriteCounterUint64(w, `vl_query_memory_limit_reached_total`, s.LimitReached)
}

//go:embed vmui
var vmuiFiles embed.FS

var vmuiFileServer = http.FileServer(http.FS(vmuiFiles))

// IsAuthKeyProtectedPath returns true for paths, which verify the corresponding -*AuthKey flag
// on their own at RequestHandler().
func IsAuthKeyProtectedPath(r *http.Request) bool {
	path := strings.ReplaceAll(r.URL.Path, "//", "/")
	return strings.HasPrefix(path, "/delete/")
}

// tenantAlias associates a human-readable name with the given tenant id.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-tenant-aliases
type tenantAlias struct {
	AccountID uint32 `json:"account_id"`
	ProjectID uint32 `json:"project_id"`
	Alias     string `json:"alias"`
}

// getTenantAliases returns tenant aliases set via the -tenantAliases command-line flag.
var getTenantAliases = sync.OnceValue(func() []tenantAlias {
	aliases, err := parseTenantAliases(*tenantAliases)
	if err != nil {
		logger.Fatalf("invalid -tenantAliases: %s", err)
	}
	return aliases
})

// parseTenantAliases parses `accountID:projectID=alias` entries from the -tenantAliases command-line flag.
//
// The result is sorted by tenant id, so the /select/tenant_aliases response doesn't depend on the order of the flag values.
func parseTenantAliases(a []string) ([]tenantAlias, error) {
	m := make(map[logstorage.TenantID]string, len(a))
	for _, s := range a {
		tenantIDStr, alias, ok := strings.Cut(s, "=")
		if !ok {
			return nil, fmt.Errorf("missing `=` delimiter in %q; expecting accountID:projectID=alias", s)
		}
		// ParseTenantID treats an empty accountID or projectID as 0 without an error,
		// so ":1=foo" would silently alias tenant 0:1 and "=foo" tenant 0:0. Reject
		// those forms instead of labelling a tenant the operator did not name.
		tenantIDStr = strings.TrimSpace(tenantIDStr)
		if tenantIDStr == "" || strings.HasPrefix(tenantIDStr, ":") || strings.HasSuffix(tenantIDStr, ":") {
			return nil, fmt.Errorf("missing accountID or projectID in %q; expecting accountID:projectID=alias", s)
		}
		tenantID, err := logstorage.ParseTenantID(tenantIDStr)
		if err != nil {
			return nil, fmt.Errorf("cannot parse tenant id from %q: %w", s, err)
		}
		alias = strings.TrimSpace(alias)
		if alias == "" {
			return nil, fmt.Errorf("missing alias in %q; expecting accountID:projectID=alias", s)
		}
		m[tenantID] = alias
	}

	aliases := make([]tenantAlias, 0, len(m))
	for tenantID, alias := range m {
		aliases = append(aliases, tenantAlias{
			AccountID: tenantID.AccountID,
			ProjectID: tenantID.ProjectID,
			Alias:     alias,
		})
	}
	sort.Slice(aliases, func(i, j int) bool {
		if aliases[i].AccountID != aliases[j].AccountID {
			return aliases[i].AccountID < aliases[j].AccountID
		}
		return aliases[i].ProjectID < aliases[j].ProjectID
	})
	return aliases, nil
}

// processTenantAliasesRequest processes /select/tenant_aliases request.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-tenant-aliases
func processTenantAliasesRequest(w http.ResponseWriter, r *http.Request) {
	writeTenantAliases(w, r, getTenantAliases())
}

// writeTenantAliases writes the given aliases to w in JSON format, keeping only the aliases
// visible to the tenant the request r is restricted to.
func writeTenantAliases(w http.ResponseWriter, r *http.Request, aliases []tenantAlias) {
	if r.Header.Get("AccountID") != "" || r.Header.Get("ProjectID") != "" {
		// The request is restricted to a single tenant - usually at vmauth side according to
		// https://docs.victoriametrics.com/victoriametrics/vmauth/#modifying-http-headers .
		// Return the alias for this tenant only, so such clients cannot discover the names of other tenants.
		// Unlike /select/tenant_ids, these requests aren't rejected - the client already knows its own tenant id,
		// while the web UI needs the alias in order to display the tenant it is restricted to.
		tenantID, err := logstorage.GetTenantIDFromRequest(r)
		if err != nil {
			httpserver.Errorf(w, r, "cannot obtain tenantID: %s", err)
			return
		}
		aliases = getTenantAliasesForTenantID(aliases, tenantID)
	}

	data, err := json.Marshal(aliases)
	if err != nil {
		httpserver.Errorf(w, r, "cannot marshal tenant aliases to JSON: %s", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if _, err := w.Write(data); err != nil {
		httpserver.Errorf(w, r, "cannot send response to the client: %s", err)
		return
	}
}

// getTenantAliasesForTenantID returns aliases for the given tenantID.
func getTenantAliasesForTenantID(aliases []tenantAlias, tenantID logstorage.TenantID) []tenantAlias {
	result := make([]tenantAlias, 0, 1)
	for _, a := range aliases {
		if a.AccountID == tenantID.AccountID && a.ProjectID == tenantID.ProjectID {
			result = append(result, a)
		}
	}
	return result
}

// RequestHandler handles select requests for VictoriaLogs
func RequestHandler(w http.ResponseWriter, r *http.Request) bool {
	path := strings.ReplaceAll(r.URL.Path, "//", "/")

	if strings.HasPrefix(path, "/delete/") {
		// The paths reported by IsAuthKeyProtectedPath() must verify the -*AuthKey before any other check.
		if !httpserver.CheckAuthFlag(w, r, deleteAuthKey) {
			return true
		}
		if !*enableDelete {
			httpserver.Errorf(w, r, "requests to /delete/* are disabled; pass -delete.enable command-line flag for enabling them; "+
				"see https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs")
			return true
		}
		deleteHandler(w, r, path)
		return true
	}

	if strings.HasPrefix(path, "/select/") {
		if *disableSelect {
			httpserver.Errorf(w, r, "requests to /select/* are disabled with -select.disable command-line flag")
			return true
		}

		return selectHandler(w, r, path)
	}

	// The internal RPC endpoints are served at /internal/rpc/* paths.
	// Accept requests to the deprecated /internal/select/* and /internal/delete/* paths,
	// since cluster components still send requests to them.
	if strings.HasPrefix(path, "/internal/select/") || strings.HasPrefix(path, "/internal/delete/") {
		path = "/internal/rpc/" + strings.TrimPrefix(path, "/internal/")
	}

	if strings.HasPrefix(path, "/internal/rpc/delete/") {
		if !*enableInternalDelete {
			httpserver.Errorf(w, r, "requests to /internal/rpc/delete/* are disabled; pass -internaldelete.enable command-line flag for enabling them; "+
				"see https://docs.victoriametrics.com/victorialogs/#how-to-delete-logs")
			return true
		}
		internalselect.RequestHandler(r.Context(), w, r, path)
		return true
	}

	if strings.HasPrefix(path, "/internal/rpc/select/") {
		if *disableInternalSelect {
			httpserver.Errorf(w, r, "requests to /internal/rpc/select/* are disabled with -internalselect.disable command-line flag")
			return true
		}
		if *disableSelect {
			httpserver.Errorf(w, r, "requests to /internal/rpc/select/* are disabled with -select.disable command-line flag")
			return true
		}
		internalselect.RequestHandler(r.Context(), w, r, path)
		return true
	}

	return false
}

func selectHandler(w http.ResponseWriter, r *http.Request, path string) bool {
	ctx := r.Context()

	if path == "/select/buildinfo" {
		httpserver.EnableCORS(w, r)

		if r.Method != http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusMethodNotAllowed)
			fmt.Fprintf(w, `{"status":"error","msg":"method %q isn't allowed"}`, r.Method)
			return true
		}

		v := buildinfo.ShortVersion()
		if v == "" {
			// buildinfo.ShortVersion() may return empty result for builds without tags
			v = buildinfo.Version
		}

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":"success","data":{"version":%q}}`, v)
		return true
	}

	if path == "/select/vmui" {
		// VMUI access via incomplete url without `/` in the end. Redirect to complete url.
		// Use relative redirect, since the hostname and path prefix may be incorrect if VictoriaLogs
		// is hidden behind vmauth or similar proxy.
		_ = r.ParseForm()
		newURL := "vmui/?" + r.Form.Encode()
		httpserver.Redirect(w, newURL)
		return true
	}
	if strings.HasPrefix(path, "/select/vmui/") {
		if strings.HasPrefix(path, "/select/vmui/static/") {
			// Allow clients caching static contents for long period of time, since it shouldn't change over time.
			// Path to static contents (such as js and css) must be changed whenever its contents is changed.
			// See https://developer.chrome.com/docs/lighthouse/performance/uses-long-cache-ttl/
			w.Header().Set("Cache-Control", "max-age=31536000")
		}
		r.URL.Path = strings.TrimPrefix(path, "/select")
		vmuiFileServer.ServeHTTP(w, r)
		return true
	}

	if path == "/select/logsql/tail" {
		logsqlTailRequests.Inc()
		// Process live tailing request without timeout, since it is OK to run live tailing requests for very long time.
		// Also do not apply concurrency limit to tail requests, since these limits are intended for non-tail requests.
		logsql.ProcessLiveTailRequest(ctx, w, r)
		return true
	}
	if strings.HasPrefix(path, "/select/vmalert/") {
		vmalertRequests.Inc()
		if len(*vmalertProxyURL) == 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprintf(w, "%s", `{"status":"error","msg":"the '-vmalert.proxyURL' command-line flag must be configured; `+
				`see https://docs.victoriametrics.com/victorialogs/#vmalert"}`)
			return true
		}
		path = strings.TrimPrefix(path, "/select")
		vmalertproxy.HandleRequest(w, r, path)
		return true
	}

	// Limit the number of concurrent queries, which can consume big amounts of CPU time.
	startTime := time.Now()
	d, err := getMaxQueryDuration(r)
	if err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return true
	}
	ctxWithTimeout, cancel := context.WithTimeout(ctx, d)
	defer cancel()

	if !incRequestConcurrency(ctxWithTimeout, w, r) {
		return true
	}
	defer decRequestConcurrency()

	executionStartTime := time.Now()

	ok := processSelectRequest(ctxWithTimeout, w, r, path, startTime)
	if !ok {
		return false
	}

	// Log slow queries without counting the time spent in the queue.
	if *logSlowQueryDuration > 0 {
		d := time.Since(executionStartTime)
		if d >= *logSlowQueryDuration {
			remoteAddr := httpserver.GetQuotedRemoteAddr(r)
			requestURI := httpserver.GetRequestURI(r)
			logger.Warnf("slow query according to -search.logSlowQueryDuration=%s: remoteAddr=%s, duration=%.3f seconds; requestURI: %q",
				*logSlowQueryDuration, remoteAddr, d.Seconds(), requestURI)
			slowQueries.Inc()
		}
	}

	logRequestErrorIfNeeded(ctxWithTimeout, w, r, startTime)
	return true
}

func logRequestErrorIfNeeded(ctx context.Context, w http.ResponseWriter, r *http.Request, startTime time.Time) {
	err := ctx.Err()
	switch err {
	case nil:
		// nothing to do
	case context.Canceled:
		// do not log canceled requests, since they are expected and legal.
	case context.DeadlineExceeded:
		err = &httpserver.ErrorWithStatusCode{
			Err: fmt.Errorf("the request couldn't be executed in %.3f seconds; possible solutions: "+
				"to optimize the query according to https://docs.victoriametrics.com/victorialogs/logsql/#performance-tips; "+
				"to increase -search.maxQueryDuration=%s; to pass bigger value to 'timeout' query arg", time.Since(startTime).Seconds(), maxQueryDuration),
			StatusCode: http.StatusServiceUnavailable,
		}
		httpserver.Errorf(w, r, "%s", err)
	default:
		httpserver.Errorf(w, r, "unexpected error: %s", err)
	}
}

func incRequestConcurrency(ctx context.Context, w http.ResponseWriter, r *http.Request) bool {
	select {
	case concurrencyLimitCh <- struct{}{}:
		// Fast path - there is a free slot in the concurrency limiter for executing the request.
		return true
	default:
		// Slow path - there are no free slots in the concurrency limiter for executing the request.
		// Wait for up to *maxQueueDuration for the query execution.
		ctxWithTimeout, cancel := context.WithTimeout(ctx, *maxQueueDuration)
		defer cancel()

		startTime := time.Now()

		concurrencyLimitReached.Inc()
		select {
		case concurrencyLimitCh <- struct{}{}:
			return true
		case <-ctxWithTimeout.Done():
			switch ctxWithTimeout.Err() {
			case context.Canceled:
				remoteAddr := httpserver.GetQuotedRemoteAddr(r)
				requestURI := httpserver.GetRequestURI(r)
				logger.Infof("client has canceled the pending request after %.3f seconds: remoteAddr=%s, requestURI: %q",
					time.Since(startTime).Seconds(), remoteAddr, requestURI)
			case context.DeadlineExceeded:
				concurrencyLimitTimeout.Inc()
				err := &httpserver.ErrorWithStatusCode{
					Err: fmt.Errorf("couldn't start executing the request in %.3f seconds, since -search.maxConcurrentRequests=%d concurrent requests "+
						"are executed. Possible solutions: to reduce query load; to add more compute resources to the server; "+
						"to increase -search.maxQueueDuration=%s; to increase -search.maxQueryDuration=%s; to increase -search.maxConcurrentRequests; "+
						"to pass bigger value to 'timeout' query arg",
						time.Since(startTime).Seconds(), *maxConcurrentRequests, maxQueueDuration, maxQueryDuration),
					StatusCode: http.StatusServiceUnavailable,
				}
				httpserver.Errorf(w, r, "%s", err)
			}
			return false
		}
	}
}

func decRequestConcurrency() {
	<-concurrencyLimitCh
}

func processSelectRequest(ctx context.Context, w http.ResponseWriter, r *http.Request, path string, startTime time.Time) bool {
	httpserver.EnableCORS(w, r)
	switch path {
	case "/select/logsql/query_time_range":
		logsqlQueryTimeRangeRequests.Inc()
		logsql.ProcessQueryTimeRangeRequest(ctx, w, r)
		return true
	case "/select/logsql/facets":
		logsqlFacetsRequests.Inc()
		logsql.ProcessFacetsRequest(ctx, w, r)
		logsqlFacetsDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/field_names":
		logsqlFieldNamesRequests.Inc()
		logsql.ProcessFieldNamesRequest(ctx, w, r)
		logsqlFieldNamesDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/field_values":
		logsqlFieldValuesRequests.Inc()
		logsql.ProcessFieldValuesRequest(ctx, w, r)
		logsqlFieldValuesDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/hits":
		logsqlHitsRequests.Inc()
		logsql.ProcessHitsRequest(ctx, w, r)
		logsqlHitsDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/query":
		logsqlQueryRequests.Inc()
		logsql.ProcessQueryRequest(ctx, w, r)
		logsqlQueryDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/stats_query":
		logsqlStatsQueryRequests.Inc()
		logsql.ProcessStatsQueryRequest(ctx, w, r)
		logsqlStatsQueryDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/stats_query_range":
		logsqlStatsQueryRangeRequests.Inc()
		logsql.ProcessStatsQueryRangeRequest(ctx, w, r)
		logsqlStatsQueryRangeDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/stream_field_names":
		logsqlStreamFieldNamesRequests.Inc()
		logsql.ProcessStreamFieldNamesRequest(ctx, w, r)
		logsqlStreamFieldNamesDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/stream_field_values":
		logsqlStreamFieldValuesRequests.Inc()
		logsql.ProcessStreamFieldValuesRequest(ctx, w, r)
		logsqlStreamFieldValuesDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/stream_ids":
		logsqlStreamIDsRequests.Inc()
		logsql.ProcessStreamIDsRequest(ctx, w, r)
		logsqlStreamIDsDuration.UpdateDuration(startTime)
		return true
	case "/select/logsql/streams":
		logsqlStreamsRequests.Inc()
		logsql.ProcessStreamsRequest(ctx, w, r)
		logsqlStreamsDuration.UpdateDuration(startTime)
		return true
	case "/select/tenant_ids":
		tenantIDsRequests.Inc()
		logsql.ProcessTenantIDsRequest(ctx, w, r)
		tenantIDsDuration.UpdateDuration(startTime)
		return true
	case "/select/tenant_aliases":
		tenantAliasesRequests.Inc()
		processTenantAliasesRequest(w, r)
		return true
	default:
		return false
	}
}

func deleteHandler(w http.ResponseWriter, r *http.Request, path string) {
	ctx := r.Context()

	switch path {
	case "/delete/run_task":
		deleteRunTaskRequests.Inc()
		processDeleteRunTaskRequest(ctx, w, r)
	case "/delete/stop_task":
		deleteStopTaskRequests.Inc()
		processDeleteStopTaskRequest(ctx, w, r)
	case "/delete/active_tasks":
		deleteActiveTasksRequests.Inc()
		processDeleteActiveTasksRequest(ctx, w, r)
	default:
		httpserver.Errorf(w, r, "unsupported path requested: %q", path)
	}
}

func processDeleteRunTaskRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, fmt.Sprintf("Only POST method is allowed; got %s.", r.Method), http.StatusMethodNotAllowed)
		return
	}

	tenantID, err := logstorage.GetTenantIDFromRequest(r)
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain tenantID: %s", err)
		return
	}

	fStr := r.FormValue("filter")
	f, err := logstorage.ParseFilter(fStr)
	if err != nil {
		httpserver.Errorf(w, r, "cannot parse filter [%s]: %s", fStr, err)
		return
	}

	// Generate taskID from the current timestamp in nanoseconds
	timestamp := time.Now().UnixNano()
	taskID := fmt.Sprintf("%d", timestamp)

	tenantIDs := []logstorage.TenantID{tenantID}
	if err := vlstorage.DeleteRunTask(ctx, taskID, timestamp, tenantIDs, f); err != nil {
		httpserver.Errorf(w, r, "cannot run delete task: %s", err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"task_id":%q}`, taskID)
}

func processDeleteStopTaskRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	taskID := r.FormValue("task_id")
	if taskID == "" {
		httpserver.Errorf(w, r, "missing task_id arg")
		return
	}

	if err := vlstorage.DeleteStopTask(ctx, taskID); err != nil {
		httpserver.Errorf(w, r, "cannot stop task with task_id=%q: %s", taskID, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"status":"ok"}`)
}

func processDeleteActiveTasksRequest(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	tasks, err := vlstorage.DeleteActiveTasks(ctx)
	if err != nil {
		httpserver.Errorf(w, r, "cannot obtain active delete tasks: %s", err)
		return
	}

	data := logstorage.MarshalDeleteTasksToJSON(tasks)

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, "%s", data)
}

// getMaxQueryDuration returns the maximum duration for query from r.
func getMaxQueryDuration(r *http.Request) (time.Duration, error) {
	s := r.FormValue("timeout")
	if s == "" {
		s = "0s"
	}
	nsecs, ok := logstorage.TryParseDuration(s)
	if !ok {
		return 0, fmt.Errorf("cannot parse duration at 'timeout=%s' arg", s)
	}
	d := time.Duration(nsecs)
	if d <= 0 || d > *maxQueryDuration {
		d = *maxQueryDuration
	}
	return d, nil
}

var (
	logsqlFacetsRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/facets"}`)
	logsqlFacetsDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/facets"}`)

	logsqlFieldNamesRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/field_names"}`)
	logsqlFieldNamesDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/field_names"}`)

	logsqlFieldValuesRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/field_values"}`)
	logsqlFieldValuesDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/field_values"}`)

	logsqlHitsRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/hits"}`)
	logsqlHitsDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/hits"}`)

	logsqlQueryRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/query"}`)
	logsqlQueryDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/query"}`)

	logsqlStatsQueryRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/stats_query"}`)
	logsqlStatsQueryDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/stats_query"}`)

	logsqlStatsQueryRangeRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/stats_query_range"}`)
	logsqlStatsQueryRangeDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/stats_query_range"}`)

	logsqlStreamFieldNamesRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/stream_field_names"}`)
	logsqlStreamFieldNamesDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/stream_field_names"}`)

	logsqlStreamFieldValuesRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/stream_field_values"}`)
	logsqlStreamFieldValuesDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/stream_field_values"}`)

	logsqlStreamIDsRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/stream_ids"}`)
	logsqlStreamIDsDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/stream_ids"}`)

	logsqlStreamsRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/streams"}`)
	logsqlStreamsDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/logsql/streams"}`)

	tenantIDsRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/tenant_ids"}`)
	tenantIDsDuration = metrics.NewSummary(`vl_http_request_duration_seconds{path="/select/tenant_ids"}`)

	// no need to track the duration for tenant_aliases requests, since they are instant
	tenantAliasesRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/tenant_aliases"}`)

	// no need to track duration for tail requests, as they usually take long time
	logsqlTailRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/tail"}`)

	// no need to track the duration for query_time_range requests, since they are instant
	logsqlQueryTimeRangeRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/logsql/query_time_range"}`)

	vmalertRequests = metrics.NewCounter(`vl_http_requests_total{path="/select/vmalert"}`)

	// no need to track duration for /delete/* requests, because they are asynchronous
	deleteRunTaskRequests     = metrics.NewCounter(`vl_http_requests_total{path="/delete/run_task"}`)
	deleteStopTaskRequests    = metrics.NewCounter(`vl_http_requests_total{path="/delete/stop_task"}`)
	deleteActiveTasksRequests = metrics.NewCounter(`vl_http_requests_total{path="/delete/active_tasks"}`)

	slowQueries = metrics.NewCounter(`vl_slow_queries_total`)
)
