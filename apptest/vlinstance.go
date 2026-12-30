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

// Vlinstance holds the state of single-node VictoriaLogs or VictoriaLogs cluster.
type Vlinstance struct {
	insertNode *vlnode

	// selectNode is the same as insertNode for single-node VictoriaLogs.
	selectNode *vlnode

	// storageNodes is empty for single-node VictoriaLogs.
	storageNodes []*Vlinstance
}

// MustStartVlsingle starts an instance of vlsingle with the given flags. It also
// sets the default flags and populates the app instance state with runtime
// values extracted from the application log (such as httpListenAddr).
//
// Stop must be called when the returned Vlinstance is no longer needed.
func MustStartVlsingle(t *testing.T, instance string, flags []string, cli *Client) *Vlinstance {
	t.Helper()

	flags = setDefaultFlags(flags, map[string]string{
		"-storageDataPath": t.TempDir(),
		"-retentionPeriod": "100y",
	})
	node := mustStartVlnode(t, instance, flags, cli)

	return &Vlinstance{
		insertNode: node,
		selectNode: node,
	}
}

// MustStartVlcluster starts VictoriaLogs cluster with the flags returned by storageFlags for the given storage node.
// storageFlags may be nil.
// It also sets the default flags and populates the app instance state with runtime
// values extracted from the application log (such as httpListenAddr).
//
// Stop must be called on the returned Vlinstance when it is no longer needed.
func MustStartVlcluster(t *testing.T, instance string, storageFlags func(node int) []string, cli *Client) *Vlinstance {
	t.Helper()

	// Start storage nodes
	storageNodeAddrs := make([]string, 3)
	storageNodes := make([]*Vlinstance, 3)
	for i := range 3 {
		storageName := fmt.Sprintf("%s-storage-%d", instance, i)
		var flags []string
		if storageFlags != nil {
			flags = storageFlags(i)
		}
		storageNodes[i] = MustStartVlsingle(t, storageName, flags, cli)
		storageNodeAddrs[i] = storageNodes[i].insertNode.httpListenAddr
	}
	storageNodeFlag := fmt.Sprintf("-storageNode=%s", strings.Join(storageNodeAddrs, ","))

	// Start insert node
	insertName := instance + "-insert"
	insertFlags := []string{
		storageNodeFlag,
		"-select.disable=true",
	}
	insertNode := mustStartVlnode(t, insertName, insertFlags, cli)

	// Start select node
	selectName := instance + "-select"
	selectFlags := []string{
		storageNodeFlag,
		"-insert.disable=true",
	}
	selectNode := mustStartVlnode(t, selectName, selectFlags, cli)

	return &Vlinstance{
		insertNode:   insertNode,
		selectNode:   selectNode,
		storageNodes: storageNodes,
	}
}

// Stop stops app.
func (app *Vlinstance) Stop() {
	for _, node := range app.storageNodes {
		node.Stop()
	}
	app.insertNode.Stop()
	if app.selectNode != app.insertNode {
		app.selectNode.Stop()
	}
}

type vlnode struct {
	*app
	*ServesMetrics

	httpListenAddr string
}

func mustStartVlnode(t *testing.T, instance string, flags []string, cli *Client) *vlnode {
	t.Helper()

	extractREs := []*regexp.Regexp{
		httpListenAddrRE,
	}

	flags = setDefaultFlags(flags, map[string]string{
		"-httpListenAddr": "127.0.0.1:0",
	})

	app, extracts := mustStartApp(t, instance, "../../bin/victoria-logs-race", flags, extractREs)

	return &vlnode{
		app: app,
		ServesMetrics: &ServesMetrics{
			metricsURL: fmt.Sprintf("http://%s/metrics", extracts[0]),
			cli:        cli,
		},
		httpListenAddr: extracts[0],
	}
}

// ForceFlush is a test helper function that forces the flushing of inserted
// data, so it becomes available for searching immediately.
func (app *Vlinstance) ForceFlush(t *testing.T) {
	t.Helper()

	url := fmt.Sprintf("http://%s/internal/force_flush", app.insertNode.httpListenAddr)
	_, statusCode := app.insertNode.cli.Post(t, url, "", nil)
	if statusCode != http.StatusOK {
		t.Fatalf("unexpected status code when querying %s: got %d, want %d", url, statusCode, http.StatusOK)
	}
}

// JSONLineWrite is a test helper function that inserts a
// collection of records in json line format by sending a HTTP
// POST request to /insert/jsonline endpoint.
//
// See https://docs.victoriametrics.com/victorialogs/data-ingestion/#json-stream-api
func (app *Vlinstance) JSONLineWrite(t *testing.T, records []string, opts IngestOpts) {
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
func (app *Vlinstance) NativeWrite(t *testing.T, records []logstorage.InsertRow, opts QueryOpts) {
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

// LogsQLQuery sends HTTP POST request to /select/logsql/query endpoint.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-logs
func (app *Vlinstance) LogsQLQuery(t *testing.T, query string, opts QueryOpts) *LogsQLQueryResponse {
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
func (app *Vlinstance) LogsQLQueryRaw(t *testing.T, query string, opts QueryOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/query", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormWithTenant(t, opts.AccountID, opts.ProjectID, url, values)
}

// Facets sends HTTP POST request to /select/logsql/facets endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-facets
func (app *Vlinstance) Facets(t *testing.T, query string, opts FacetsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/facets", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// FieldNames sends HTTP POST request to /select/logsql/field_names endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names
func (app *Vlinstance) FieldNames(t *testing.T, query string, opts FieldNamesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/field_names", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// FieldValues sends HTTP POST request to /select/logsql/field_values endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values
func (app *Vlinstance) FieldValues(t *testing.T, query string, opts FieldValuesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/field_values", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// StreamFieldNames sends HTTP POST request to /select/logsql/stream_field_names endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names
func (app *Vlinstance) StreamFieldNames(t *testing.T, query string, opts StreamFieldNamesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stream_field_names", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// StreamFieldValues sends HTTP POST request to /select/logsql/stream_field_values endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values
func (app *Vlinstance) StreamFieldValues(t *testing.T, query string, opts StreamFieldValuesOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stream_field_values", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// Streams sends HTTP POST request to /select/logsql/streams endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-streams
func (app *Vlinstance) Streams(t *testing.T, query string, opts StreamsOpts) string {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/streams", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostFormSuccess(t, url, values)
}

// Hits sends HTTP POST request to /select/logsql/hits endpoint and returns the plain response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats
func (app *Vlinstance) Hits(t *testing.T, query string, opts HitsOpts) string {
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
func (app *Vlinstance) StatsQueryRaw(t *testing.T, query string, opts StatsQueryOpts) (string, int) {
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
func (app *Vlinstance) StatsQueryRangeRaw(t *testing.T, query string, opts StatsQueryRangeOpts) (string, int) {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/stats_query_range", app.selectNode.httpListenAddr)
	return app.selectNode.cli.PostForm(t, url, values)
}

// LiveTail sends HTTP POST request to /select/logsql/tail endpoint and returns the response.
//
// The caller must call Close on the returned response.
//
// See https://docs.victoriametrics.com/victorialogs/querying/#live-tailing
func (app *Vlinstance) LiveTail(t *testing.T, query string, opts LiveTailOpts) *LiveTailResponse {
	t.Helper()

	values := opts.asURLValues()
	values.Add("query", query)

	url := fmt.Sprintf("http://%s/select/logsql/tail", app.selectNode.httpListenAddr)
	res, cancel := app.selectNode.cli.postFormWithTenantStream(t, opts.AccountID, opts.ProjectID, url, values)
	return newLiveTailResponse(res, cancel)
}

// HTTPAddr returns the address at which single-node VictoriaLogs is listening
// for http connections.
func (app *Vlinstance) HTTPAddr() string {
	if len(app.storageNodes) > 0 {
		panic("BUG: HTTPAddr() cannot be called for VictoriaLogs cluster")
	}
	return app.insertNode.httpListenAddr
}

// StorageNodes returns the instances that store the data, i.e. the leaves of the storage node tree.
// Single-node VictoriaLogs is its own only storage node.
func (app *Vlinstance) StorageNodes() []*Vlinstance {
	if len(app.storageNodes) == 0 {
		return []*Vlinstance{app}
	}
	var nodes []*Vlinstance
	for _, node := range app.storageNodes {
		nodes = append(nodes, node.StorageNodes()...)
	}
	return nodes
}

// StorageNode returns the i-th storage node of VictoriaLogs cluster, allowing direct log ingestion that bypasses the insert node.
func (app *Vlinstance) StorageNode(i int) *Vlinstance {
	return app.storageNodes[i]
}
