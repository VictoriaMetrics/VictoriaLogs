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

func TestLogMessageProcessor_AddRowDebugDroppedRow(t *testing.T) {
	cp := &CommonParams{Debug: true}
	lmp := &logMessageProcessor{
		cp: cp,
		lr: logstorage.GetLogRows(nil, nil, nil, nil, ""),
	}
	defer logstorage.PutLogRows(lmp.lr)

	droppedBefore := rowsDroppedTotalDebug.Get()
	lmp.AddRow(1, []logstorage.Field{{Name: strings.Repeat("x", 129), Value: "value"}}, -1)
	if n := lmp.lr.RowsCount(); n != 0 {
		t.Fatalf("unexpected rows after rejected AddRow; got %d; want 0", n)
	}
	if n := rowsDroppedTotalDebug.Get(); n != droppedBefore {
		t.Fatalf("unexpected debug drops after rejected AddRow; got %d; want %d", n, droppedBefore)
	}

	lmp.AddRow(2, []logstorage.Field{{Name: "_msg", Value: "valid"}}, -1)
	if n := lmp.lr.RowsCount(); n != 0 {
		t.Fatalf("unexpected rows after valid AddRow in debug mode; got %d; want 0", n)
	}
	if n := rowsDroppedTotalDebug.Get(); n != droppedBefore+1 {
		t.Fatalf("unexpected debug drops after valid AddRow; got %d; want %d", n, droppedBefore+1)
	}
}

func TestLogMessageProcessor_AddInsertRowDebugDroppedRow(t *testing.T) {
	cp := &CommonParams{Debug: true}
	lmp := &logMessageProcessor{
		cp: cp,
		lr: logstorage.GetLogRows(nil, nil, nil, nil, ""),
	}
	defer logstorage.PutLogRows(lmp.lr)

	st := logstorage.GetStreamTags()
	streamTagsCanonical := string(st.MarshalCanonical(nil))
	logstorage.PutStreamTags(st)

	droppedBefore := rowsDroppedTotalDebug.Get()
	lmp.AddInsertRow(&logstorage.InsertRow{
		StreamTagsCanonical: streamTagsCanonical,
		Fields:              []logstorage.Field{{Name: strings.Repeat("x", 129), Value: "value"}},
	})
	if n := lmp.lr.RowsCount(); n != 0 {
		t.Fatalf("unexpected rows after rejected AddInsertRow; got %d; want 0", n)
	}
	if n := rowsDroppedTotalDebug.Get(); n != droppedBefore {
		t.Fatalf("unexpected debug drops after rejected AddInsertRow; got %d; want %d", n, droppedBefore)
	}

	lmp.AddInsertRow(&logstorage.InsertRow{
		StreamTagsCanonical: streamTagsCanonical,
		Fields:              []logstorage.Field{{Name: "_msg", Value: "valid"}},
	})
	if n := lmp.lr.RowsCount(); n != 0 {
		t.Fatalf("unexpected rows after valid AddInsertRow in debug mode; got %d; want 0", n)
	}
	if n := rowsDroppedTotalDebug.Get(); n != droppedBefore+1 {
		t.Fatalf("unexpected debug drops after valid AddInsertRow; got %d; want %d", n, droppedBefore+1)
	}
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
