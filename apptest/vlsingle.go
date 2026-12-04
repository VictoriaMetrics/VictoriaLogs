package apptest

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlstorage/netinsert"
	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

// Vlsingle holds the state of single-node VictoriaLogs.
type Vlsingle struct {
	node *vlnode

	storageDataPath string
}

// MustStartVlsingle starts an instance of vlsingle with the given flags. It also
// sets the default flags and populates the app instance state with runtime
// values extracted from the application log (such as httpListenAddr).
//
// Stop must be called when the returned Vlsingle is no longer needed.
func MustStartVlsingle(t *testing.T, instance string, flags []string, cli *Client) *Vlsingle {
	t.Helper()

	flags = setDefaultFlags(flags, map[string]string{
		"-storageDataPath": t.TempDir(),
		"-retentionPeriod": "100y",
	})
	node, extracts := mustStartVlnode(t, instance, flags, cli, []*regexp.Regexp{
		logsStorageDataPathRE,
	})

	return &Vlsingle{
		node: node,

		storageDataPath: extracts[0],
	}
}

// Stop stops app.
func (app *Vlsingle) Stop() {
	app.node.Stop()
}

type vlnode struct {
	*app
	*ServesMetrics

	httpListenAddr string
}

func mustStartVlnode(t *testing.T, instance string, flags []string, cli *Client, extraExtractREs []*regexp.Regexp) (*vlnode, []string) {
	t.Helper()

	extractREs := []*regexp.Regexp{
		httpListenAddrRE,
	}
	extractREs = append(extractREs, extraExtractREs...)

	flags = setDefaultFlags(flags, map[string]string{
		"-httpListenAddr": "127.0.0.1:0",
	})

	app, extracts := mustStartApp(t, instance, "../../bin/victoria-logs-race", flags, extractREs)

	node := &vlnode{
		app: app,
		ServesMetrics: &ServesMetrics{
			metricsURL: fmt.Sprintf("http://%s/metrics", extracts[0]),
			cli:        cli,
		},
		httpListenAddr: extracts[0],
	}
	return node, extracts[1:]
}

// ForceFlush is a test helper function that forces the flushing of inserted
// data, so it becomes available for searching immediately.
func (app *Vlsingle) ForceFlush(t *testing.T) {
	t.Helper()

	url := fmt.Sprintf("http://%s/internal/force_flush", app.node.httpListenAddr)
	_, statusCode := app.node.cli.Post(t, url, "", nil)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when querying %s: got %d, want %d", url, statusCode, http.StatusOK)
	}
}

// JSONLineWrite is a test helper function that inserts a
// collection of records in json line format by sending a HTTP
// POST request to /insert/jsonline endpoint.
//
// See https://docs.victoriametrics.com/victorialogs/data-ingestion/#json-stream-api
func (app *Vlsingle) JSONLineWrite(t *testing.T, records []string, opts IngestOpts) {
	t.Helper()

	data := []byte(strings.Join(records, "\n"))

	url := fmt.Sprintf("http://%s/insert/jsonline", app.node.httpListenAddr)
	uv := opts.asURLValues()
	uvs := uv.Encode()
	if len(uvs) > 0 {
		url += "?" + uvs
	}

	_, statusCode := app.node.cli.PostWithTenant(t, opts.AccountID, opts.ProjectID, url, "text/plain", data)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when sending data to %s: got %d, want %d", url, statusCode, http.StatusOK)
	}
}

// NativeWrite is a test helper function that sends a collection of records
// to /insert/native API.
//
// See https://github.com/VictoriaMetrics/VictoriaLogs/blob/master/app/vlinsert/nativeinsert/nativeinsert.go
func (app *Vlsingle) NativeWrite(t *testing.T, records []logstorage.InsertRow, opts QueryOpts) {
	t.Helper()
	var data []byte
	for _, record := range records {
		data = record.Marshal(data)
	}
	dstURL := fmt.Sprintf("http://%s/insert/native", app.node.httpListenAddr)
	uv := opts.asURLValues()
	uv.Add("version", netinsert.ProtocolVersion)
	dstURL += "?" + uv.Encode()

	_, statusCode := app.node.cli.PostWithTenant(t, opts.AccountID, opts.ProjectID, dstURL, "application/octet-stream", data)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when sending data to %s: got %d, want %d", dstURL, statusCode, http.StatusOK)
	}
}

// LogsQLQuery sends HTTP POST request to /select/logsql/query endpoint.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-logs
func (app *Vlsingle) LogsQLQuery(t *testing.T, query string, opts QueryOpts) *LogsQLQueryResponse {
	t.Helper()

	res, statusCode := app.LogsQLQueryRaw(t, query, opts)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected response status code for query %q: got %d; want %d; response\n%s", query, statusCode, http.StatusOK, res)
	}
	return NewLogsQLQueryResponse(t, res)
}

// LogsQLQueryRaw sends HTTP POST request to /select/logsql/query endpoint and returns the plain response with status code.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-logs
func (app *Vlsingle) LogsQLQueryRaw(t *testing.T, query string, opts QueryOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/query", app.node.httpListenAddr)
	return app.node.cli.PostFormWithTenant(t, opts.AccountID, opts.ProjectID, url, values)
}

// FieldNames sends HTTP POST request to /select/logsql/field_names endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names
func (app *Vlsingle) FieldNames(t *testing.T, query string, opts FieldNamesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/field_names", app.node.httpListenAddr)
	return app.node.cli.PostFormSuccess(t, url, values)
}

// FieldValues sends HTTP POST request to /select/logsql/field_values endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values
func (app *Vlsingle) FieldValues(t *testing.T, query string, opts FieldValuesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/field_values", app.node.httpListenAddr)
	return app.node.cli.PostFormSuccess(t, url, values)
}

// StreamFieldNames sends HTTP POST request to /select/logsql/stream_field_names endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names
func (app *Vlsingle) StreamFieldNames(t *testing.T, query string, opts StreamFieldNamesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stream_field_names", app.node.httpListenAddr)
	return app.node.cli.PostFormSuccess(t, url, values)
}

// StreamFieldValues sends HTTP POST request to /select/logsql/stream_field_values endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values
func (app *Vlsingle) StreamFieldValues(t *testing.T, query string, opts StreamFieldValuesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stream_field_values", app.node.httpListenAddr)
	return app.node.cli.PostFormSuccess(t, url, values)
}

// Streams sends HTTP POST request to /select/logsql/streams endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-streams
func (app *Vlsingle) Streams(t *testing.T, query string, opts StreamsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/streams", app.node.httpListenAddr)
	return app.node.cli.PostFormSuccess(t, url, values)
}

// Hits sends HTTP POST request to /select/logsql/hits endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats
func (app *Vlsingle) Hits(t *testing.T, query string, opts HitsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/hits", app.node.httpListenAddr)
	return app.node.cli.PostFormSuccess(t, url, values)
}

// StatsQueryRaw is a test helper function that performs
// a POST to /select/logsql/stats_query and returns raw body and status code.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats
func (app *Vlsingle) StatsQueryRaw(t *testing.T, query string, opts StatsQueryOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stats_query", app.node.httpListenAddr)
	return app.node.cli.PostForm(t, url, values)
}

// StatsQueryRangeRaw is a test helper function that performs
// a POST to /select/logsql/stats_query_range and returns raw body and status code.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats
func (app *Vlsingle) StatsQueryRangeRaw(t *testing.T, query string, opts StatsQueryRangeOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stats_query_range", app.node.httpListenAddr)
	return app.node.cli.PostForm(t, url, values)
}

// TenantIDs sends HTTP POST request to /select/tenant_ids endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-tenants
func (app *Vlsingle) TenantIDs(t *testing.T, opts QueryOpts) string {
	t.Helper()

	url := fmt.Sprintf("http://%s/select/tenant_ids", app.node.httpListenAddr)
	res, statusCode := app.node.cli.PostFormWithTenant(t, opts.AccountID, opts.ProjectID, url, opts.asURLValues())
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code from %s: %d; want %d; response\n%s", url, statusCode, http.StatusOK, res)
	}
	return res
}

// LiveTail sends HTTP POST request to /select/logsql/tail endpoint and returns the response.
//
// The caller must call Close on the returned response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#live-tailing
func (app *Vlsingle) LiveTail(t *testing.T, query string, opts LiveTailOpts) *LiveTailResponse {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/tail", app.node.httpListenAddr)
	res, cancel := app.node.cli.postFormWithTenantStream(t, opts.AccountID, opts.ProjectID, url, values)
	return newLiveTailResponse(res, cancel)
}

// HTTPAddr returns the address at which the vlsingle process is listening
// for http connections.
func (app *Vlsingle) HTTPAddr() string {
	return app.node.httpListenAddr
}

// String returns the string representation of the vlsingle app state.
func (app *Vlsingle) String() string {
	return fmt.Sprintf("{app: %s storageDataPath: %q httpListenAddr: %q}", app.node.app, app.storageDataPath, app.node.httpListenAddr)
}
