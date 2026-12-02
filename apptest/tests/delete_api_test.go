package tests

import (
	"net/http"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

// TestVlsingleDeleteAPICSRF verifies that the log deletion endpoints reject GET and cross-origin requests.
//
// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1635
func TestVlsingleDeleteAPICSRF(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()

	sut := tc.MustStartVlsingle("vlsingle", []string{
		"-delete.enable=true",
	})
	baseURL := "http://" + sut.HTTPAddr()

	f := func(method, path, secFetchSite string, wantStatus int) {
		t.Helper()

		req, err := http.NewRequest(method, baseURL+path, nil)
		if err != nil {
			t.Fatalf("cannot create request: %s", err)
		}
		if secFetchSite != "" {
			req.Header.Set("Sec-Fetch-Site", secFetchSite)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("cannot send request: %s", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != wantStatus {
			t.Fatalf("unexpected status code for %s %s with Sec-Fetch-Site=%q: got %d; want %d", method, path, secFetchSite, resp.StatusCode, wantStatus)
		}
	}

	for _, path := range []string{"/delete/run_task?filter=app:del", "/delete/stop_task?task_id=123"} {
		// Requests with safe methods must be rejected with 405.
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			f(method, path, "", http.StatusMethodNotAllowed)
		}

		// Cross-origin browser requests must be rejected with 403.
		f(http.MethodPost, path, "cross-site", http.StatusForbidden)
	}

	// Same-origin browser requests and non-browser requests must be accepted.
	f(http.MethodPost, "/delete/run_task?filter=app:del", "same-origin", http.StatusOK)
	f(http.MethodPost, "/delete/run_task?filter=app:del", "", http.StatusOK)
}

// TestVlsingleDeleteAPIAuthKey verifies that the -deleteAuthKey command-line flag protects the /delete/* endpoints.
func TestVlsingleDeleteAPIAuthKey(t *testing.T) {
	tc := apptest.NewTestCase(t)
	defer tc.Stop()

	sut := tc.MustStartVlsingle("vlsingle", []string{
		"-delete.enable=true",
		"-deleteAuthKey=top-secret",
	})
	cli := tc.Client()
	baseURL := "http://" + sut.HTTPAddr()

	f := func(method, path string, wantStatus int) {
		t.Helper()
		if body, statusCode := cli.Do(t, method, baseURL+path, "", nil); statusCode != wantStatus {
			t.Fatalf("unexpected status code for %s %s: got %d; want %d; body\n%s", method, path, statusCode, wantStatus, body)
		}
	}

	// Requests without the matching authKey must be rejected with 401, including the read-only /delete/active_tasks.
	f(http.MethodPost, "/delete/run_task?filter=app:del", http.StatusUnauthorized)
	f(http.MethodPost, "/delete/run_task?filter=app:del&authKey=wrong", http.StatusUnauthorized)
	f(http.MethodGet, "/delete/active_tasks?authKey=wrong", http.StatusUnauthorized)

	// Requests with the matching authKey must be accepted.
	f(http.MethodPost, "/delete/run_task?filter=app:del&authKey=top-secret", http.StatusOK)
}
