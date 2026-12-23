package apptest

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlstorage/netinsert"
	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

// Vlcluster holds the state of a VictoriaLogs cluster.
type Vlcluster struct {
	storageNodes []*Vlsingle
	insertNode   *vlnode
	selectNode   *vlnode
}

// MustStartVlcluster starts VictoriaLogs cluster with the given storageFlags for storage nodes.
// It also sets the default flags and populates the app instance state with runtime
// values extracted from the application log (such as httpListenAddr).
//
// Stop must be called on the returned Vlcluster when it is no longer needed.
func MustStartVlcluster(t *testing.T, instance string, storageFlags []string, cli *Client) *Vlcluster {
	t.Helper()

	// Start storage nodes
	storageNodeAddrs := make([]string, 3)
	storageNodes := make([]*Vlsingle, 3)
	for i := range 3 {
		storageName := fmt.Sprintf("%s-storage-%d", instance, i)
		storageNodes[i] = MustStartVlsingle(t, storageName, storageFlags, cli)
		storageNodeAddrs[i] = storageNodes[i].node.httpListenAddr
	}
	storageNodeFlag := fmt.Sprintf("-storageNode=%s", strings.Join(storageNodeAddrs, ","))

	// Start insert node
	insertName := instance + "-insert"
	insertFlags := []string{
		storageNodeFlag,
		"-select.disable=true",
	}
	insertNode, _ := mustStartVlnode(t, insertName, insertFlags, cli, nil)

	// Start select node
	selectName := instance + "-select"
	selectFlags := []string{
		storageNodeFlag,
		"-insert.disable=true",
	}
	selectNode, _ := mustStartVlnode(t, selectName, selectFlags, cli, nil)

	return &Vlcluster{
		storageNodes: storageNodes,
		insertNode:   insertNode,
		selectNode:   selectNode,
	}
}

// Stop stops app.
func (app *Vlcluster) Stop() {
	for _, node := range app.storageNodes {
		node.Stop()
	}
	app.insertNode.Stop()
	app.selectNode.Stop()
}

// ForceFlush is a test helper function that forces the flushing of inserted
// data, so it becomes available for searching immediately.
func (app *Vlcluster) ForceFlush(t *testing.T) {
	t.Helper()

	url := fmt.Sprintf("http://%s/internal/force_flush", app.insertNode.httpListenAddr)

	_, statusCode := app.insertNode.cli.Post(t, url, "", nil)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when querying %s: got %d; want %d", url, statusCode, http.StatusOK)
	}
}

// JSONLineWrite is a test helper function that inserts a
// collection of records in json line format by sending a HTTP
// POST request to /insert/jsonline endpoint.
//
// See https://docs.victoriametrics.com/victorialogs/data-ingestion/#json-stream-api
func (app *Vlcluster) JSONLineWrite(t *testing.T, records []string, opts IngestOpts) {
	t.Helper()

	data := []byte(strings.Join(records, "\n"))

	url := fmt.Sprintf("http://%s/insert/jsonline", app.insertNode.httpListenAddr)
	uv := opts.asURLValues()
	uvs := uv.Encode()
	if len(uvs) > 0 {
		url += "?" + uvs
	}

	_, statusCode := app.insertNode.cli.PostWithTenant(t, opts.AccountID, opts.ProjectID, url, "text/plain", data)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when sending data to %s: got %d, want %d", url, statusCode, http.StatusOK)
	}
}

// NativeWrite is a test helper function that sends a collection of records
// to /insert/native API.
//
// See https://github.com/VictoriaMetrics/VictoriaLogs/blob/master/app/vlinsert/nativeinsert/nativeinsert.go
func (app *Vlcluster) NativeWrite(t *testing.T, records []logstorage.InsertRow, opts QueryOpts) {
	t.Helper()
	var data []byte
	for _, record := range records {
		data = record.Marshal(data)
	}
	dstURL := fmt.Sprintf("http://%s/insert/native", app.insertNode.httpListenAddr)
	uv := opts.asURLValues()
	uv.Add("version", netinsert.ProtocolVersion)
	dstURL += "?" + uv.Encode()

	_, statusCode := app.insertNode.cli.PostWithTenant(t, opts.AccountID, opts.ProjectID, dstURL, "application/octet-stream", data)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when sending data to %s: got %d, want %d", dstURL, statusCode, http.StatusOK)
	}
}

// LogsQLQuery is a test helper function that performs query by sending a HTTP POST request to /select/logsql/query endpoint.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-logs
func (app *Vlcluster) LogsQLQuery(t *testing.T, query string, opts QueryOpts) *LogsQLQueryResponse {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/query", app.selectNode.httpListenAddr)
	res, statusCode := app.selectNode.cli.PostFormWithTenant(t, opts.AccountID, opts.ProjectID, url, values)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code from %s: %d; want %d", url, statusCode, http.StatusOK)
	}
	return NewLogsQLQueryResponse(t, res)
}

// Facets sends the given query to /select/logsql/facets and returns the response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-facets
func (app *Vlcluster) Facets(t *testing.T, query string, opts FacetsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/facets", app.selectNode.httpListenAddr)
	res, statusCode := app.selectNode.cli.PostForm(t, url, values)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code from %s: %d; want %d", url, statusCode, http.StatusOK)
	}
	return res
}

// FieldNames sends HTTP POST request to /select/logsql/field_names endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names
func (app *Vlcluster) FieldNames(t *testing.T, query string, opts FieldNamesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/field_names", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// FieldValues sends HTTP POST request to /select/logsql/field_values endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values
func (app *Vlcluster) FieldValues(t *testing.T, query string, opts FieldValuesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/field_values", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// StreamFieldNames sends HTTP POST request to /select/logsql/stream_field_names endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names
func (app *Vlcluster) StreamFieldNames(t *testing.T, query string, opts StreamFieldNamesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stream_field_names", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// StreamFieldValues sends HTTP POST request to /select/logsql/stream_field_values endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values
func (app *Vlcluster) StreamFieldValues(t *testing.T, query string, opts StreamFieldValuesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stream_field_values", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// Streams sends HTTP POST request to /select/logsql/streams endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-streams
func (app *Vlcluster) Streams(t *testing.T, query string, opts StreamsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/streams", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// Hits sends HTTP POST request to /select/logsql/hits endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats
func (app *Vlcluster) Hits(t *testing.T, query string, opts HitsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/hits", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// StatsQueryRaw is a test helper function that performs
// a POST to /select/logsql/stats_query and returns raw body and status code.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats
func (app *Vlcluster) StatsQueryRaw(t *testing.T, query string, opts StatsQueryOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stats_query", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostForm(t, url, values)
}

// StatsQueryRangeRaw is a test helper function that performs
// a POST to /select/logsql/stats_query_range and returns raw body and status code.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats
func (app *Vlcluster) StatsQueryRangeRaw(t *testing.T, query string, opts StatsQueryRangeOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stats_query_range", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostForm(t, url, values)
}

// LogsQLQueryRaw sends HTTP POST request to /select/logsql/query endpoint and returns the plain response with status code.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-logs
func (app *Vlcluster) LogsQLQueryRaw(t *testing.T, query string, opts QueryOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/query", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormWithTenant(t, opts.AccountID, opts.ProjectID, url, values)
}

// LiveTail sends HTTP POST request to /select/logsql/tail endpoint and returns the response.
//
// The caller must call Close on the returned response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#live-tailing
func (app *Vlcluster) LiveTail(t *testing.T, query string, opts LiveTailOpts) *LiveTailResponse {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/tail", app.selectNode.httpListenAddr)
	res, cancel := app.selectNode.cli.postFormWithTenantStream(t, opts.AccountID, opts.ProjectID, url, values)
	return newLiveTailResponse(res, cancel)
}

// StorageNode returns the i-th storage node, allowing direct log ingestion that bypasses the insert node.
func (app *Vlcluster) StorageNode(i int) *Vlsingle {
	return app.storageNodes[i]
}

// String returns the string representation of the app state.
func (app *Vlcluster) String() string {
	return "Vlcluster"
}
