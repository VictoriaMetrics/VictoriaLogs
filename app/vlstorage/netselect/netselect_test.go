package netselect

import (
	"errors"
	"net/http"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httpserver"
)

func TestGetPartialResponseError(t *testing.T) {
	errUnavailable := &errUnavailableBackend{
		err: errors.New("cannot connect to storage node"),
	}
	errResponse := errors.New("unexpected response status code")

	f := func(errs []error, allowPartialResponse, isPartialExpected bool, errExpected error) {
		t.Helper()

		isPartial, err := getPartialResponseError(errs, allowPartialResponse)
		if isPartial != isPartialExpected {
			t.Fatalf("unexpected isPartial; got %v; want %v", isPartial, isPartialExpected)
		}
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
	f([]error{nil, nil}, false, false, nil)
	f([]error{nil, errUnavailable}, false, false, errUnavailable)

	// partial responses are allowed
	f([]error{nil, nil}, true, false, nil)
	f([]error{nil, errUnavailable}, true, true, nil)
	f([]error{errUnavailable, errUnavailable}, true, false, errUnavailable)
	f([]error{errUnavailable, errResponse}, true, false, errResponse)
	f([]error{errResponse, nil}, true, false, errResponse)

	// handleError() returns nil for the query canceled because of an error at another backend.
	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1935
	f([]error{nil, errResponse}, true, false, errResponse)
}
