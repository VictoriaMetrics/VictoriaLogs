package tests

import (
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

func TestFacetsResponse(t *testing.T) {
	testSingleAndCluster(t, testFacetsResponse)
}

func testFacetsResponse(t *testing.T, sut *apptest.Vlinstance) {
	ingestRecords := []string{
		`{"_msg":"abc","x":"y","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"def","x":"y","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"gh","x":"y","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"aa","x":"z","_time":"2025-01-01T01:00:00Z"}`,
		`{"_msg":"aa","x":"y","_time":"2025-01-01T01:00:00Z"}`,
	}
	sut.JSONLineWrite(t, ingestRecords, apptest.IngestOpts{
		StreamFields: "x",
	})
	sut.ForceFlush(t)

	response := sut.Facets(t, "*", apptest.FacetsOpts{})
	responseExpected := `{"facets":[{"field_name":"_msg","values":[{"field_value":"aa","hits":2},{"field_value":"abc","hits":1},{"field_value":"def","hits":1},{"field_value":"gh","hits":1}]},{"field_name":"_stream","values":[{"field_value":"{x=\"y\"}","hits":4},{"field_value":"{x=\"z\"}","hits":1}]},{"field_name":"_stream_id","values":[{"field_value":"00000000000000002ad05e686f093d33c2870f9717572b26","hits":4},{"field_value":"0000000000000000a721e815b30ad0d7ddf4ef8814d74251","hits":1}]},{"field_name":"x","values":[{"field_value":"y","hits":4},{"field_value":"z","hits":1}]}]}`
	if response != responseExpected {
		t.Fatalf("unexpected response\ngot\n%s\nwant\n%s", response, responseExpected)
	}
}

func TestFieldNamesResponse(t *testing.T) {
	testSingleAndCluster(t, testFieldNamesResponse)
}

func testFieldNamesResponse(t *testing.T, sut *apptest.Vlinstance) {
	ingestRecords := []string{
		`{"_time":"2025-06-05T14:30:19.088007Z","foo":"bar","x":"y"}`,
		`{"_time":"2025-06-06T14:30:19.088007Z","foo":"bar","x":"z"}`,
	}
	sut.JSONLineWrite(t, ingestRecords, apptest.IngestOpts{})
	sut.ForceFlush(t)

	f := func(query, filter string, ignorePipes bool, responseExpected string) {
		t.Helper()

		ignorePipesStr := ""
		if ignorePipes {
			ignorePipesStr = "1"
		}

		response := sut.FieldNames(t, query, apptest.FieldNamesOpts{
			Filter:      filter,
			IgnorePipes: ignorePipesStr,
		})
		if response != responseExpected {
			t.Fatalf("unexpected response\ngot\n%s\nwant\n%s", response, responseExpected)
		}
	}

	// 'select all' query
	query := "*"
	responseExpected := `{"values":[{"value":"_msg","hits":2},{"value":"_stream","hits":2},{"value":"_stream_id","hits":2},{"value":"_time","hits":2},{"value":"foo","hits":2},{"value":"x","hits":2}]}`
	f(query, "", false, responseExpected)
	f(query, "", true, responseExpected)

	// non-empty filter
	query = "*"
	responseExpected = `{"values":[{"value":"foo","hits":2}]}`
	f(query, "o", false, responseExpected)
	f(query, "o", true, responseExpected)

	// select logs matching x:=y
	query = "x:=y"
	responseExpected = `{"values":[{"value":"_msg","hits":1},{"value":"_stream","hits":1},{"value":"_stream_id","hits":1},{"value":"_time","hits":1},{"value":"foo","hits":1},{"value":"x","hits":1}]}`
	f(query, "", false, responseExpected)
	f(query, "", true, responseExpected)

	// select logs with additional pipe
	query = "* | format 'abc' as new_field"
	responseExpected = `{"values":[{"value":"_msg","hits":2},{"value":"_stream","hits":2},{"value":"_stream_id","hits":2},{"value":"_time","hits":2},{"value":"foo","hits":2},{"value":"new_field","hits":2},{"value":"x","hits":2}]}`
	f(query, "", false, responseExpected)

	responseExpected = `{"values":[{"value":"_msg","hits":2},{"value":"_stream","hits":2},{"value":"_stream_id","hits":2},{"value":"_time","hits":2},{"value":"foo","hits":2},{"value":"x","hits":2}]}`
	f(query, "", true, responseExpected)
}

func TestFieldValuesResponse(t *testing.T) {
	testSingleAndCluster(t, testFieldValuesResponse)
}

func testFieldValuesResponse(t *testing.T, sut *apptest.Vlinstance) {
	ingestRecords := []string{
		`{"_time":"2025-06-05T14:30:19.088007Z","foo":"bar","x":"y"}`,
		`{"_time":"2025-06-06T14:30:19.088007Z","foo":"bar","x":"z"}`,
	}
	sut.JSONLineWrite(t, ingestRecords, apptest.IngestOpts{})
	sut.ForceFlush(t)

	f := func(query, field, filter string, ignorePipes bool, responseExpected string) {
		t.Helper()

		ignorePipesStr := ""
		if ignorePipes {
			ignorePipesStr = "1"
		}

		response := sut.FieldValues(t, query, apptest.FieldValuesOpts{
			Field:       field,
			Filter:      filter,
			IgnorePipes: ignorePipesStr,
		})
		if response != responseExpected {
			t.Fatalf("unexpected response\ngot\n%s\nwant\n%s", response, responseExpected)
		}
	}

	// 'select all' query
	query := "*"
	field := "x"
	responseExpected := `{"values":[{"value":"y","hits":1},{"value":"z","hits":1}]}`
	f(query, field, "", false, responseExpected)
	f(query, field, "", true, responseExpected)

	// non-empty filter
	query = "*"
	field = "x"
	responseExpected = `{"values":[{"value":"z","hits":1}]}`
	f(query, field, "z", false, responseExpected)
	f(query, field, "z", true, responseExpected)

	// select logs matching x:=y
	query = "x:=y"
	field = "foo"
	responseExpected = `{"values":[{"value":"bar","hits":1}]}`
	f(query, field, "", false, responseExpected)
	f(query, field, "", true, responseExpected)

	// select logs with additional pipe
	query = "* | format 'abc' as new_field"
	field = "new_field"
	responseExpected = `{"values":[{"value":"abc","hits":2}]}`
	f(query, field, "", false, responseExpected)

	responseExpected = `{"values":[{"value":"","hits":2}]}`
	f(query, field, "", true, responseExpected)

	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1278
	records := []string{
		`{"_time":"2026-03-27T11:54:59Z","hits":"foo"}`,
		`{"_time":"2026-03-27T11:55:59Z","hits":"bar"}`,
		`{"_time":"2026-03-27T11:56:59Z","hits":"foo"}`,
	}
	sut.JSONLineWrite(t, records, apptest.IngestOpts{})
	sut.ForceFlush(t)

	query = "_time:[2026-03-27T11:50:00Z, 2026-03-27T12:00:00Z)"
	field = "hits"
	responseExpected = `{"values":[{"value":"foo","hits":2},{"value":"bar","hits":1}]}`
	f(query, field, "", false, responseExpected)
}

func TestStreamFieldNamesResponse(t *testing.T) {
	testSingleAndCluster(t, testStreamFieldNamesResponse)
}

func testStreamFieldNamesResponse(t *testing.T, sut *apptest.Vlinstance) {
	ingestRecords := []string{
		`{"_time":"2025-06-05T14:30:19.088007Z","foo":"bar","x":"y"}`,
		`{"_time":"2025-06-06T14:30:19.088007Z","foo":"bar","x":"z"}`,
	}
	sut.JSONLineWrite(t, ingestRecords, apptest.IngestOpts{
		StreamFields: "foo,x",
	})
	sut.ForceFlush(t)

	f := func(query, filter string, ignorePipes bool, responseExpected string) {
		t.Helper()

		ignorePipesStr := ""
		if ignorePipes {
			ignorePipesStr = "1"
		}

		response := sut.StreamFieldNames(t, query, apptest.StreamFieldNamesOpts{
			Filter:      filter,
			IgnorePipes: ignorePipesStr,
		})
		if response != responseExpected {
			t.Fatalf("unexpected response\ngot\n%s\nwant\n%s", response, responseExpected)
		}
	}

	// 'select all' query
	query := "*"
	responseExpected := `{"values":[{"value":"foo","hits":2},{"value":"x","hits":2}]}`
	f(query, "", false, responseExpected)
	f(query, "", true, responseExpected)

	// non-empty filter
	query = "*"
	responseExpected = `{"values":[{"value":"x","hits":2}]}`
	f(query, "x", false, responseExpected)
	f(query, "x", true, responseExpected)

	// select logs matching x:=y
	query = "x:=y"
	responseExpected = `{"values":[{"value":"foo","hits":1},{"value":"x","hits":1}]}`
	f(query, "", false, responseExpected)
	f(query, "", true, responseExpected)

	// select logs with additional pipe
	query = "* | format 'abc' as new_field | set_stream_fields new_field, x"
	responseExpected = `{"values":[{"value":"new_field","hits":2},{"value":"x","hits":2}]}`
	f(query, "", false, responseExpected)

	responseExpected = `{"values":[{"value":"foo","hits":2},{"value":"x","hits":2}]}`
	f(query, "", true, responseExpected)
}

func TestStreamFieldValuesResponse(t *testing.T) {
	testSingleAndCluster(t, testStreamFieldValuesResponse)
}

func testStreamFieldValuesResponse(t *testing.T, sut *apptest.Vlinstance) {
	ingestRecords := []string{
		`{"_time":"2025-06-05T14:30:19.088007Z","foo":"bar","x":"y"}`,
		`{"_time":"2025-06-06T14:30:19.088007Z","foo":"bar","x":"z"}`,
	}
	sut.JSONLineWrite(t, ingestRecords, apptest.IngestOpts{
		StreamFields: "foo,x",
	})
	sut.ForceFlush(t)

	f := func(query, field, filter string, ignorePipes bool, responseExpected string) {
		t.Helper()

		ignorePipesStr := ""
		if ignorePipes {
			ignorePipesStr = "1"
		}

		response := sut.StreamFieldValues(t, query, apptest.StreamFieldValuesOpts{
			Field:       field,
			Filter:      filter,
			IgnorePipes: ignorePipesStr,
		})
		if response != responseExpected {
			t.Fatalf("unexpected response\ngot\n%s\nwant\n%s", response, responseExpected)
		}
	}

	// 'select all' query
	query := "*"
	field := "x"
	responseExpected := `{"values":[{"value":"y","hits":1},{"value":"z","hits":1}]}`
	f(query, field, "", false, responseExpected)
	f(query, field, "", true, responseExpected)

	// non-empty filter
	query = "*"
	field = "x"
	responseExpected = `{"values":[{"value":"y","hits":1}]}`
	f(query, field, "y", false, responseExpected)
	f(query, field, "y", true, responseExpected)

	// select logs matching x:=y
	query = "x:=y"
	field = "foo"
	responseExpected = `{"values":[{"value":"bar","hits":1}]}`
	f(query, field, "", false, responseExpected)
	f(query, field, "", true, responseExpected)

	// select logs with additional pipe
	query = "* | format 'abc' as new_field | set_stream_fields new_field, x"
	field = "new_field"
	responseExpected = `{"values":[{"value":"abc","hits":2}]}`
	f(query, field, "", false, responseExpected)

	responseExpected = `{"values":[]}`
	f(query, field, "", true, responseExpected)
}

func TestStreamsResponse(t *testing.T) {
	testSingleAndCluster(t, testStreamsResponse)
}

func testStreamsResponse(t *testing.T, sut *apptest.Vlinstance) {
	ingestRecords := []string{
		`{"_time":"2025-06-05T14:30:19.088007Z","foo":"bar","x":"y"}`,
		`{"_time":"2025-06-06T14:30:19.088007Z","foo":"bar","x":"z"}`,
	}
	sut.JSONLineWrite(t, ingestRecords, apptest.IngestOpts{
		StreamFields: "foo,x",
	})
	sut.ForceFlush(t)

	f := func(query string, ignorePipes bool, responseExpected string) {
		t.Helper()

		ignorePipesStr := ""
		if ignorePipes {
			ignorePipesStr = "1"
		}

		response := sut.Streams(t, query, apptest.StreamsOpts{
			IgnorePipes: ignorePipesStr,
		})
		if response != responseExpected {
			t.Fatalf("unexpected response\ngot\n%s\nwant\n%s", response, responseExpected)
		}
	}

	// 'select all' query
	query := "*"
	responseExpected := `{"values":[{"value":"{foo=\"bar\",x=\"y\"}","hits":1},{"value":"{foo=\"bar\",x=\"z\"}","hits":1}]}`
	f(query, false, responseExpected)
	f(query, true, responseExpected)

	// select logs matching x:=y
	query = "x:=y"
	responseExpected = `{"values":[{"value":"{foo=\"bar\",x=\"y\"}","hits":1}]}`
	f(query, false, responseExpected)
	f(query, true, responseExpected)

	// select logs with additional pipe
	query = "* | format 'abc' as new_field | set_stream_fields new_field, x"
	responseExpected = `{"values":[{"value":"{new_field=\"abc\",x=\"y\"}","hits":1},{"value":"{new_field=\"abc\",x=\"z\"}","hits":1}]}`
	f(query, false, responseExpected)

	responseExpected = `{"values":[{"value":"{foo=\"bar\",x=\"y\"}","hits":1},{"value":"{foo=\"bar\",x=\"z\"}","hits":1}]}`
	f(query, true, responseExpected)
}

func TestFacetsFieldLimits(t *testing.T) {
	t.Parallel()

	rows := []string{
		`{"x":"p","b":"3"}`,
		`{"x":"q","b":"3"}`,
		`{"x":"p","b":"54","c":"d"}`,
	}
	write := func(t *testing.T, node *apptest.Vlinstance, rows []string) {
		t.Helper()
		node.JSONLineWrite(t, rows, apptest.IngestOpts{StreamFields: "b"})
		node.ForceFlush(t)
	}
	check := func(t *testing.T, sut *apptest.Vlinstance) {
		t.Helper()
		got := sut.Facets(t, "* | fields x", apptest.FacetsOpts{})
		want := `{"facets":[{"field_name":"x","values":[{"field_value":"p","hits":2},{"field_value":"q","hits":1}]}]}`
		if got != want {
			t.Fatalf("unexpected facets for x\ngot\n%s\nwant\n%s", got, want)
		}

		f := func(opts apptest.FacetsOpts, want string) {
			t.Helper()
			got := sut.Facets(t, "* | fields b,c,x", opts)
			if got != want {
				t.Fatalf("unexpected facets for %+v\ngot\n%s\nwant\n%s", opts, got, want)
			}
		}
		f(apptest.FacetsOpts{MaxValuesPerField: "1", KeepConstFields: "1"},
			`{"facets":[{"field_name":"c","values":[{"field_value":"d","hits":1}]}]}`)
		f(apptest.FacetsOpts{Limit: "1", MaxValueLen: "1", KeepConstFields: "1"},
			`{"facets":[{"field_name":"c","values":[{"field_value":"d","hits":1}]},{"field_name":"x","values":[{"field_value":"p","hits":2}]}]}`)
	}

	t.Run("single", func(t *testing.T) {
		tc := apptest.NewTestCase(t)
		defer tc.Stop()
		sut := tc.MustStartDefaultVlsingle()
		write(t, sut, rows)
		check(t, sut)
	})
	t.Run("cluster", func(t *testing.T) {
		tc := apptest.NewTestCase(t)
		defer tc.Stop()
		sut := tc.MustStartDefaultVlcluster()

		// Both nodes contribute x=p, and each has a different constant b.
		write(t, sut.StorageNode(0), rows[:2])
		write(t, sut.StorageNode(1), rows[2:])
		check(t, sut)
	})
}
