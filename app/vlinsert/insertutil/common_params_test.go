package insertutil

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestGetCommonParams_RemoveEmptyTokens(t *testing.T) {
	f := func(headers map[string]string, streamFieldsExpected, timeFieldsExpected []string, isTimeFieldSetExpected bool, extraFieldsExpected int) {
		t.Helper()

		r := httptest.NewRequest("POST", "http://example.com/insert", nil)
		for k, v := range headers {
			r.Header.Set(k, v)
		}

		cp, err := GetCommonParams(r)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		if !slicesEqual(cp.StreamFields, streamFieldsExpected) {
			t.Fatalf("unexpected StreamFields; got %q; want %q", cp.StreamFields, streamFieldsExpected)
		}
		if !slicesEqual(cp.TimeFields, timeFieldsExpected) {
			t.Fatalf("unexpected TimeFields; got %q; want %q", cp.TimeFields, timeFieldsExpected)
		}
		if cp.IsTimeFieldSet != isTimeFieldSetExpected {
			t.Fatalf("unexpected IsTimeFieldSet; got %v; want %v", cp.IsTimeFieldSet, isTimeFieldSetExpected)
		}
		if len(cp.ExtraFields) != extraFieldsExpected {
			t.Fatalf("unexpected ExtraFields len; got %d; want %d", len(cp.ExtraFields), extraFieldsExpected)
		}
	}

	f(map[string]string{
		"VL-Stream-Fields": "collector,,service.name",
	}, []string{"collector", "service.name"}, []string{"_time"}, false, 0)

	f(map[string]string{
		"VL-Time-Field": ",  observedTimestamp, ",
	}, nil, []string{"observedTimestamp"}, true, 0)

	f(map[string]string{
		"VL-Time-Field": ",,",
	}, nil, []string{"_time"}, false, 0)

	f(map[string]string{
		"VL-Extra-Fields": "a=b,, c=d",
	}, nil, []string{"_time"}, false, 2)
}

func TestLogMessageProcessorAddRow_Debug(t *testing.T) {
	f := func(fields []logstorage.Field, debugDroppedExpected uint64) {
		t.Helper()

		lmp := &logMessageProcessor{
			cp: &CommonParams{Debug: true},
			lr: logstorage.GetLogRows(nil, nil, nil, nil, "", ""),
		}
		defer logstorage.PutLogRows(lmp.lr)

		droppedBefore := rowsDroppedTotalDebug.Get()
		lmp.AddRow(1, fields, -1)
		if n := lmp.lr.RowsCount(); n != 0 {
			t.Fatalf("unexpected rows; got %d; want 0", n)
		}
		if n := rowsDroppedTotalDebug.Get() - droppedBefore; n != debugDroppedExpected {
			t.Fatalf("unexpected debug drops; got %d; want %d", n, debugDroppedExpected)
		}
	}

	// the row is rejected by LogRows because of too long field name
	f([]logstorage.Field{{Name: strings.Repeat("x", 129), Value: "value"}}, 0)

	// valid row
	f([]logstorage.Field{{Name: "_msg", Value: "valid"}}, 1)
}

func TestLogMessageProcessorAddInsertRow_Debug(t *testing.T) {
	f := func(fields []logstorage.Field, debugDroppedExpected uint64) {
		t.Helper()

		lmp := &logMessageProcessor{
			cp: &CommonParams{Debug: true},
			lr: logstorage.GetLogRows(nil, nil, nil, nil, "", ""),
		}
		defer logstorage.PutLogRows(lmp.lr)

		st := logstorage.GetStreamTags()
		streamTagsCanonical := string(st.MarshalCanonical(nil))
		logstorage.PutStreamTags(st)

		droppedBefore := rowsDroppedTotalDebug.Get()
		lmp.AddInsertRow(&logstorage.InsertRow{
			StreamTagsCanonical: streamTagsCanonical,
			Fields:              fields,
		})
		if n := lmp.lr.RowsCount(); n != 0 {
			t.Fatalf("unexpected rows; got %d; want 0", n)
		}
		if n := rowsDroppedTotalDebug.Get() - droppedBefore; n != debugDroppedExpected {
			t.Fatalf("unexpected debug drops; got %d; want %d", n, debugDroppedExpected)
		}
	}

	// the row is rejected by LogRows because of too long field name
	f([]logstorage.Field{{Name: strings.Repeat("x", 129), Value: "value"}}, 0)

	// valid row
	f([]logstorage.Field{{Name: "_msg", Value: "valid"}}, 1)
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
