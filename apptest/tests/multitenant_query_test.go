package tests

import (
	"net/http"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

// TestVlsingleMultitenantQuery verifies multitenant querying at single-node VictoriaLogs.
//
// See https://docs.victoriametrics.com/victorialogs/#multitenant-querying
func TestVlsingleMultitenantQuery(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()
	sut := tc.MustStartDefaultVlsingle()

	testMultitenantQuery(t, sut)
}

// TestVlclusterMultitenantQuery verifies multitenant querying at VictoriaLogs cluster.
//
// See https://docs.victoriametrics.com/victorialogs/#multitenant-querying
func TestVlclusterMultitenantQuery(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()
	sut := tc.MustStartDefaultVlcluster()

	testMultitenantQuery(t, sut)
}

type multitenantQueryApp interface {
	JSONLineWrite(t *testing.T, records []string, opts apptest.IngestOpts)
	ForceFlush(t *testing.T)
	LogsQLQuery(t *testing.T, query string, opts apptest.QueryOpts) *apptest.LogsQLQueryResponse
	LogsQLQueryRaw(t *testing.T, query string, opts apptest.QueryOpts) (string, int)
	TenantIDs(t *testing.T, opts apptest.QueryOpts) string
}

func testMultitenantQuery(t *testing.T, sut multitenantQueryApp) {
	t.Helper()

	ingest := func(accountID, projectID string, records []string) {
		t.Helper()
		sut.JSONLineWrite(t, records, apptest.IngestOpts{
			AccountID: accountID,
			ProjectID: projectID,
		})
	}
	ingest("1", "11", []string{
		`{"_msg":"a1","user":"alice","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"a2","user":"bob","_time":"2025-01-01T01:00:01Z"}`,
	})
	ingest("1", "12", []string{
		`{"_msg":"b1","user":"carol","_time":"2025-01-01T01:00:02Z"}`,
	})
	ingest("2", "21", []string{
		`{"_msg":"c1","user":"alice","_time":"2025-01-01T01:00:03Z"}`,
	})
	sut.ForceFlush(t)

	f := func(query string, opts apptest.QueryOpts, responseExpected []string) {
		t.Helper()

		got := sut.LogsQLQuery(t, query+" | keep _msg, vl_account_id, vl_project_id", opts)
		wantResponse := &apptest.LogsQLQueryResponse{
			LogLines: responseExpected,
		}
		assertLogsQLResponseEqual(t, got, wantResponse)
	}

	multitenant := apptest.QueryOpts{
		AccountID: "multitenant",
	}

	// all the tenants
	f(`*`, multitenant, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"a2","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})

	// all the projects for the given account
	f(`vl_account_id:1`, multitenant, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"a2","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})

	// a single tenant
	f(`vl_account_id:1 vl_project_id:12`, multitenant, []string{
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})

	// multiple accounts
	f(`vl_account_id:in(1,2) user:alice`, multitenant, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})

	// the given project across all the accounts
	f(`vl_project_id:21`, multitenant, []string{
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})

	// tenant labels in stream filters
	f(`{vl_account_id="1",vl_project_id!="11"}`, multitenant, []string{
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})

	// the subquery selects tenants on its own
	f(`vl_account_id:1 user:in(vl_account_id:2 | fields user)`, multitenant, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
	})

	// ProjectID header is ignored for multitenant queries
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		ProjectID: "12",
	}, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"a2","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})

	// tenant_ids limits multitenant queries
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:*"},
	}, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"a2","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:12,2:21"},
	}, []string{
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})

	// `*` matches any AccountID
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"*:12,2:*"},
	}, []string{
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"*:*", "1:12"},
	}, []string{
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})

	// multiple tenant_ids args are combined with AND
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:*,2:21", "1:11,2:*"},
	}, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"a2","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"c1","vl_account_id":"2","vl_project_id":"21"}`,
	})

	// tenant_ids is combined with extra_filters
	f(`*`, apptest.QueryOpts{
		AccountID:    "multitenant",
		TenantIDs:    []string{"1:*"},
		ExtraFilters: []string{"vl_project_id:12"},
	}, []string{
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})

	// tenant_ids without `*` is intersected with other tenant_ids args, including tenants without logs
	f(`*`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"5:0,1:12,1:11", "1:*,2:21"},
	}, []string{
		`{"_msg":"a1","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"a2","vl_account_id":"1","vl_project_id":"11"}`,
		`{"_msg":"b1","vl_account_id":"1","vl_project_id":"12"}`,
	})
	f(`user:in(vl_account_id:2 | fields user)`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:11,1:12"},
	}, nil)

	// tenant_ids applies to subqueries
	f(`user:in(vl_account_id:2 | fields user)`, apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:*"},
	}, nil)

	// tenant_ids allows the tenant from AccountID and ProjectID headers
	f(`*`, apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "11",
		TenantIDs: []string{"1:*"},
	}, []string{
		`{"_msg":"a1"}`,
		`{"_msg":"a2"}`,
	})

	f(`*`, apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "11",
		TenantIDs: []string{"1:11,2:21"},
	}, []string{
		`{"_msg":"a1"}`,
		`{"_msg":"a2"}`,
	})

	f(`*`, apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "11",
		TenantIDs: []string{"*:11"},
	}, []string{
		`{"_msg":"a1"}`,
		`{"_msg":"a2"}`,
	})

	// tenant_ids doesn't change the tenant of single-tenant queries, which is 0:0 without AccountID and ProjectID headers
	f(`*`, apptest.QueryOpts{
		TenantIDs: []string{"1:11,2:21"},
	}, nil)

	// tenant_ids doesn't allow the tenant from AccountID and ProjectID headers
	f(`*`, apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "11",
		TenantIDs: []string{"2:*"},
	}, nil)
	f(`*`, apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "11",
		TenantIDs: []string{"1:*", "1:12"},
	}, nil)

	fError := func(opts apptest.QueryOpts, errExpected string) {
		t.Helper()

		res, statusCode := sut.LogsQLQueryRaw(t, "*", opts)
		if statusCode != http.StatusBadRequest {
			t.Fatalf("unexpected status code; got %d; want %d; response: %s", statusCode, http.StatusBadRequest, res)
		}
		if !strings.Contains(res, errExpected) {
			t.Fatalf("unexpected response; got %q; want it to contain %q", res, errExpected)
		}
	}

	// invalid AccountID header
	fError(apptest.QueryOpts{
		AccountID: "foo",
	}, "cannot obtain tenantID")

	// invalid tenant_ids
	fError(apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:foo"},
	}, "`tenant_ids=1:foo`")

	fTenantIDs := func(opts apptest.QueryOpts, resultExpected string) {
		t.Helper()

		result := sut.TenantIDs(t, opts)
		if result != resultExpected {
			t.Fatalf("unexpected /select/tenant_ids response\ngot\n%s\nwant\n%s", result, resultExpected)
		}
	}

	// all the tenants
	fTenantIDs(apptest.QueryOpts{}, `[{"account_id":1,"project_id":11},{"account_id":1,"project_id":12},{"account_id":2,"project_id":21}]`)
	fTenantIDs(multitenant, `[{"account_id":1,"project_id":11},{"account_id":1,"project_id":12},{"account_id":2,"project_id":21}]`)

	// tenant_ids and extra_filters limit the returned tenants
	fTenantIDs(apptest.QueryOpts{
		TenantIDs: []string{"1:*"},
	}, `[{"account_id":1,"project_id":11},{"account_id":1,"project_id":12}]`)
	fTenantIDs(apptest.QueryOpts{
		AccountID: "multitenant",
		TenantIDs: []string{"1:*,2:21", "1:11,2:*"},
	}, `[{"account_id":1,"project_id":11},{"account_id":2,"project_id":21}]`)
	fTenantIDs(apptest.QueryOpts{
		TenantIDs: []string{"*:11,*:21"},
	}, `[{"account_id":1,"project_id":11},{"account_id":2,"project_id":21}]`)
	fTenantIDs(apptest.QueryOpts{
		ExtraFilters: []string{"vl_project_id:21"},
	}, `[{"account_id":2,"project_id":21}]`)

	// tenant_ids without `*` returns the listed tenants even if they have no logs
	fTenantIDs(apptest.QueryOpts{
		TenantIDs: []string{"1:11,5:0"},
	}, `[{"account_id":1,"project_id":11},{"account_id":5,"project_id":0}]`)
	fTenantIDs(apptest.QueryOpts{
		TenantIDs:    []string{"1:11,5:0", "1:*"},
		ExtraFilters: []string{"vl_project_id:11"},
	}, `[{"account_id":1,"project_id":11}]`)
	fTenantIDs(apptest.QueryOpts{
		ExtraStreamFilters: []string{`{vl_account_id="1",vl_project_id=~"1[2-9]"}`},
	}, `[{"account_id":1,"project_id":12}]`)

	// AccountID and ProjectID headers return only the given tenant
	fTenantIDs(apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "12",
	}, `[{"account_id":1,"project_id":12}]`)
	fTenantIDs(apptest.QueryOpts{
		AccountID: "1",
		ProjectID: "12",
		TenantIDs: []string{"2:*"},
	}, `[]`)
}
