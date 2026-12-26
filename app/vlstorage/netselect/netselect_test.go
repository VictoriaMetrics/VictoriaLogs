package netselect

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httpserver"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promauth"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestGetFirstError(t *testing.T) {
	errUnavailable := &errUnavailableBackend{
		err: errors.New("cannot connect to storage node"),
	}
	errResponse := errors.New("unexpected response status code")

	f := func(errs []error, allowPartialResponse bool, errExpected error) {
		t.Helper()

		err := getFirstError(errs, allowPartialResponse)
		if errExpected == nil {
			if err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			return
		}

		if !errors.Is(err, errExpected) {
			t.Fatalf("unexpected error\ngot\n%v\nwant the error wrapping\n%v", err, errExpected)
		}
		esc, ok := errors.AsType[*httpserver.ErrorWithStatusCode](err)
		if !ok || esc.StatusCode != http.StatusBadGateway {
			t.Fatalf("expecting %d status code for the error %v", http.StatusBadGateway, err)
		}
	}

	// partial responses are disallowed
	f([]error{nil, nil}, false, nil)
	f([]error{nil, errUnavailable}, false, errUnavailable)

	// partial responses are allowed
	f([]error{nil, nil}, true, nil)
	f([]error{nil, errUnavailable}, true, nil)
	f([]error{errUnavailable, errUnavailable}, true, errUnavailable)
	f([]error{errUnavailable, errResponse}, true, errResponse)
	f([]error{errResponse, nil}, true, errResponse)

	// handleError() returns nil for the query canceled because of an error at another backend.
	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1935
	f([]error{nil, errResponse}, true, errResponse)
}

func TestStorageRunQueryColocatedFields(t *testing.T) {
	f := func(colocatedFields [][]string, nodesPlacements [][]string, qStr string, queriesExpected []string) {
		t.Helper()

		var mu sync.Mutex
		var queries []string
		var addrs []string
		for i := range 2 {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/internal/rpc/select/placements" {
					data, err := json.Marshal(nodesPlacements[i])
					if err != nil {
						t.Errorf("cannot marshal placements: %s", err)
					}
					w.Write(data)
					return
				}

				query := r.FormValue("query")
				mu.Lock()
				queries = append(queries, query)
				mu.Unlock()

				qs := &logstorage.QueryStats{
					QueryCompleteness: logstorage.QueryCompletenessComplete,
				}
				b := []byte{1}
				b = qs.CreateDataBlock(0).Marshal(b)
				w.Write(encoding.MarshalUint64(nil, uint64(len(b))))
				w.Write(b)
			}))
			defer srv.Close()
			addrs = append(addrs, strings.TrimPrefix(srv.URL, "http://"))
		}

		ac, err := (&promauth.Options{}).NewConfig()
		if err != nil {
			t.Fatalf("cannot create auth config: %s", err)
		}
		s := NewStorage(addrs, []*promauth.Config{ac, ac}, []bool{false, false}, true, colocatedFields)
		defer s.MustStop()

		q, err := logstorage.ParseQueryAtTimestamp(qStr, 1e18)
		if err != nil {
			t.Fatalf("cannot parse query: %s", err)
		}
		var qs logstorage.QueryStats
		qctx := logstorage.NewQueryContext(context.Background(), &qs, []logstorage.TenantID{{}}, q, false, nil)
		if err := s.RunQuery(qctx, func(_ uint, _ *logstorage.DataBlock) {}); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		var uniqQueries []string
		for _, query := range queries {
			if !slices.Contains(uniqQueries, query) {
				uniqQueries = append(uniqQueries, query)
			}
		}
		slices.Sort(uniqQueries)
		if !reflect.DeepEqual(uniqQueries, queriesExpected) {
			t.Fatalf("unexpected queries\ngot\n%q\nwant\n%q", uniqQueries, queriesExpected)
		}
	}

	const q = "* | stats by (a) count() x"
	colocated := []string{"* | stats by (a) count(*) as x"}
	remote := []string{"* | stats_remote by (a) count(*) as x"}

	// colocated fields aren't set
	f(nil, [][]string{{"a@1/2#0"}, {"a@1/2#1"}}, q, remote)

	// logs spread by the colocated field
	f([][]string{{"a"}}, [][]string{{"a@1/2#0"}, {"a@1/2#1"}}, q, colocated)

	// logs weren't spread by the inserting node
	f([][]string{{"a"}}, [][]string{{""}, {""}}, q, colocated)

	// vlinsert spreads logs without a field
	f([][]string{{"a"}}, [][]string{{"@1/2#0"}, {"@1/2#1"}}, q, remote)

	// only the class of logs rerouted from the first node to the second node is processed in the usual way
	f([][]string{{"a"}}, [][]string{{"a@1/2#0"}, {"a@1/2#1", "a@1/2#0"}}, q, []string{
		"!_placement_classes(a,2,0) | stats by (a) count(*) as x",
		"_placement_classes(a,2,0) | stats_remote by (a) count(*) as x",
	})

	// logs spread in different ways
	f([][]string{{"a"}}, [][]string{{"a@1/2#0"}, {"?"}}, q, remote)
	f([][]string{{"a"}}, [][]string{{"a@1/2#0"}, {"b@1/2#1"}}, q, remote)
	f([][]string{{"a"}}, [][]string{{"a@1/2#0", "a@1/2#1"}, {"a@1/2#0", "a@1/2#1"}}, q, remote)

	// colocated fields do not change the query
	f([][]string{{"b"}}, [][]string{{""}, {""}}, q, remote)
}
