package logstorage

import (
	"reflect"
	"testing"
)

func TestLogRows_WildcardIgnoreFields(t *testing.T) {
	type opts struct {
		rows []string

		streamFields []string
		ignoreFields []string
		extraFields  []Field

		resultExpected []string
	}

	f := func(o opts) {
		t.Helper()

		lr := GetLogRows(o.streamFields, o.ignoreFields, nil, o.extraFields, "foobar", "")
		defer PutLogRows(lr)

		tid := TenantID{
			AccountID: 123,
			ProjectID: 456,
		}

		p := GetJSONParser()
		defer PutJSONParser(p)
		for i, r := range o.rows {
			if err := p.ParseLogMessage([]byte(r), nil, ""); err != nil {
				t.Fatalf("unexpected error when parsing %q: %s", r, err)
			}
			timestamp := int64(i)*1_000 + 1
			lr.mustAdd(tid, timestamp, p.Fields)
		}

		var result []string
		for i := range o.rows {
			s := lr.GetRowString(i)
			result = append(result, s)
		}
		if !reflect.DeepEqual(result, o.resultExpected) {
			t.Fatalf("unexpected result\ngot\n%v\nwant\n%v", result, o.resultExpected)
		}
	}

	o := opts{
		rows: []string{
			`{"foo.a":"bar","foo.b":"abc","z":"abc","x":"y","_msg":"aaa","foobar":"b"}`,
			`{"_msg":"x"}`,
		},
		streamFields: []string{"foo.a", "foo.b", "foobar"},
		ignoreFields: []string{"foo.*", "x"},
		extraFields: []Field{
			{
				Name:  "foo.a",
				Value: "1234",
			},
		},
		resultExpected: []string{
			`{"_msg":"aaa","_stream":"{foo.a=\"1234\",foobar=\"b\"}","_time":"1970-01-01T00:00:00.000000001Z","foo.a":"1234","foobar":"b","z":"abc"}`,
			`{"_msg":"x","_stream":"{foo.a=\"1234\"}","_time":"1970-01-01T00:00:00.000001001Z","foo.a":"1234"}`,
		},
	}
	f(o)
}

func TestLogRows_StreamFieldsOverride(t *testing.T) {
	type opts struct {
		rows []string

		streamFieldsLen int
		ignoreFields    []string

		resultExpected []string
	}

	f := func(o opts) {
		t.Helper()

		lr := GetLogRows(nil, o.ignoreFields, nil, nil, "foobar", "")
		defer PutLogRows(lr)

		tid := TenantID{
			AccountID: 123,
			ProjectID: 456,
		}

		p := GetJSONParser()
		defer PutJSONParser(p)
		for i, r := range o.rows {
			if err := p.ParseLogMessage([]byte(r), nil, ""); err != nil {
				t.Fatalf("unexpected error when parsing %q: %s", r, err)
			}
			timestamp := int64(i)*1_000 + 1
			lr.MustAdd(tid, timestamp, p.Fields, o.streamFieldsLen)
		}

		var result []string
		for i := range o.rows {
			s := lr.GetRowString(i)
			result = append(result, s)
		}
		if !reflect.DeepEqual(result, o.resultExpected) {
			t.Fatalf("unexpected result\ngot\n%v\nwant\n%v", result, o.resultExpected)
		}
	}

	var o opts

	o = opts{
		rows: []string{
			`{"xyz":"123","foo":"bar","_msg":"abc"}`,
			`{"xyz":"bar","_msg":"abc"}`,
			`{"xyz":"123","_msg":"abc"}`,
		},
		streamFieldsLen: 1,
		resultExpected: []string{
			`{"_msg":"abc","_stream":"{xyz=\"123\"}","_time":"1970-01-01T00:00:00.000000001Z","foo":"bar","xyz":"123"}`,
			`{"_msg":"abc","_stream":"{xyz=\"bar\"}","_time":"1970-01-01T00:00:00.000001001Z","xyz":"bar"}`,
			`{"_msg":"abc","_stream":"{xyz=\"123\"}","_time":"1970-01-01T00:00:00.000002001Z","xyz":"123"}`,
		},
	}
	f(o)

	o = opts{
		rows: []string{
			`{"foo":"bar","_msg":"abc"}`,
			`{"xyz":"bar","_msg":"abc"}`,
			`{"xyz":"123","_msg":"abc"}`,
		},
		streamFieldsLen: 0,
		ignoreFields:    []string{"xyz", "qwert"},
		resultExpected: []string{
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000000001Z","foo":"bar"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000001001Z"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z"}`,
		},
	}
	f(o)

	// normalize _stream
	o = opts{
		rows: []string{
			`{"_msg":"abc","_stream":"{service=\"foo\"}","service":"foo"}`, // remains the same
			`{"_msg":"abc","_stream":"{service=\"bar\"}","service":"foo"}`, // 'service' tag is outdated
			`{"_msg":"abc","_stream":"{service=\"baz\"}"}`,                 // 'service' field is missing
		},
		streamFieldsLen: -1,
		resultExpected: []string{
			`{"_msg":"abc","_stream":"{service=\"foo\"}","_time":"1970-01-01T00:00:00.000000001Z","service":"foo"}`,
			`{"_msg":"abc","_stream":"{service=\"foo\"}","_time":"1970-01-01T00:00:00.000001001Z","service":"foo"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z"}`,
		},
	}
	f(o)
}

func TestLogRows_DefaultMsgValue(t *testing.T) {
	type opts struct {
		rows []string

		streamFields     []string
		ignoreFields     []string
		decolorizeFields []string
		extraFields      []Field
		defaultMsgValue  string

		resultExpected []string
	}

	f := func(o opts) {
		t.Helper()

		lr := GetLogRows(o.streamFields, o.ignoreFields, o.decolorizeFields, o.extraFields, o.defaultMsgValue, "")
		defer PutLogRows(lr)

		tid := TenantID{
			AccountID: 123,
			ProjectID: 456,
		}

		p := GetJSONParser()
		defer PutJSONParser(p)
		for i, r := range o.rows {
			if err := p.ParseLogMessage([]byte(r), nil, ""); err != nil {
				t.Fatalf("unexpected error when parsing %q: %s", r, err)
			}
			timestamp := int64(i)*1_000 + 1
			lr.mustAdd(tid, timestamp, p.Fields)
		}

		var result []string
		for i := range o.rows {
			s := lr.GetRowString(i)
			result = append(result, s)
		}
		if !reflect.DeepEqual(result, o.resultExpected) {
			t.Fatalf("unexpected result\ngot\n%v\nwant\n%v", result, o.resultExpected)
		}
	}

	var o opts

	f(o)

	// default options
	o = opts{
		rows: []string{
			`{"foo":"bar"}`,
			`{}`,
			`{"foo":"bar","a":"b"}`,
		},
		resultExpected: []string{
			`{"_stream":"{}","_time":"1970-01-01T00:00:00.000000001Z","foo":"bar"}`,
			`{"_stream":"{}","_time":"1970-01-01T00:00:00.000001001Z"}`,
			`{"_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z","a":"b","foo":"bar"}`,
		},
	}
	f(o)

	// stream fields
	o = opts{
		rows: []string{
			`{"x":"y","foo":"bar"}`,
			`{"x":"y","foo":"bar","abc":"de"}`,
			`{}`,
		},
		streamFields: []string{"foo", "abc"},
		resultExpected: []string{
			`{"_stream":"{foo=\"bar\"}","_time":"1970-01-01T00:00:00.000000001Z","foo":"bar","x":"y"}`,
			`{"_stream":"{abc=\"de\",foo=\"bar\"}","_time":"1970-01-01T00:00:00.000001001Z","abc":"de","foo":"bar","x":"y"}`,
			`{"_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z"}`,
		},
	}
	f(o)

	// ignore fields
	o = opts{
		rows: []string{
			`{"x":"y","foo":"bar"}`,
			`{"x":"y"}`,
			`{}`,
		},
		streamFields: []string{"foo", "abc", "x"},
		ignoreFields: []string{"foo"},
		resultExpected: []string{
			`{"_stream":"{x=\"y\"}","_time":"1970-01-01T00:00:00.000000001Z","x":"y"}`,
			`{"_stream":"{x=\"y\"}","_time":"1970-01-01T00:00:00.000001001Z","x":"y"}`,
			`{"_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z"}`,
		},
	}
	f(o)

	// extra fields
	o = opts{
		rows: []string{
			`{"x":"y","foo":"bar"}`,
			`{}`,
		},
		streamFields: []string{"foo", "abc", "x"},
		ignoreFields: []string{"foo"},
		extraFields: []Field{
			{
				Name:  "foo",
				Value: "test",
			},
			{
				Name:  "abc",
				Value: "1234",
			},
		},
		resultExpected: []string{
			`{"_stream":"{abc=\"1234\",foo=\"test\",x=\"y\"}","_time":"1970-01-01T00:00:00.000000001Z","abc":"1234","foo":"test","x":"y"}`,
			`{"_stream":"{abc=\"1234\",foo=\"test\"}","_time":"1970-01-01T00:00:00.000001001Z","abc":"1234","foo":"test"}`,
		},
	}
	f(o)

	// default _msg value
	o = opts{
		rows: []string{
			`{"x":"y","foo":"bar"}`,
			`{"_msg":"ppp"}`,
			`{"abc":"ppp"}`,
		},
		streamFields:    []string{"abc", "x"},
		defaultMsgValue: "qwert",
		resultExpected: []string{
			`{"_msg":"qwert","_stream":"{x=\"y\"}","_time":"1970-01-01T00:00:00.000000001Z","foo":"bar","x":"y"}`,
			`{"_msg":"ppp","_stream":"{}","_time":"1970-01-01T00:00:00.000001001Z"}`,
			`{"_msg":"qwert","_stream":"{abc=\"ppp\"}","_time":"1970-01-01T00:00:00.000002001Z","abc":"ppp"}`,
		},
	}
	f(o)

	// decolorize with _msg field
	o = opts{
		rows: []string{
			`{"_msg":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `","abc":"de","bar":"baz"}`,
			`{"":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `","abc":"de","bar":"baz"}`,
			`{"_msg":"abc","bar":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `"}`,
			`{"_msg":"abc","bar":"baz","x":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `"}`,
		},
		decolorizeFields: []string{"_msg", "bar"},
		resultExpected: []string{
			`{"_msg":"fooERROR bar","_stream":"{}","_time":"1970-01-01T00:00:00.000000001Z","abc":"de","bar":"baz"}`,
			`{"_msg":"fooERROR bar","_stream":"{}","_time":"1970-01-01T00:00:00.000001001Z","abc":"de","bar":"baz"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z","bar":"fooERROR bar"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000003001Z","bar":"baz","x":"\u001b[mfoo\u001b[1;31mERROR bar\u001b[10;5H"}`,
		},
	}
	f(o)

	// decolorize with "" field name (canonical _msg field)
	o = opts{
		rows: []string{
			`{"_msg":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `","abc":"de","bar":"baz"}`,
			`{"":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `","abc":"de","bar":"baz"}`,
			`{"_msg":"abc","bar":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `"}`,
			`{"_msg":"abc","bar":"baz","x":"` + "\x1b[mfoo\x1b[1;31mERROR bar\x1b[10;5H" + `"}`,
		},
		decolorizeFields: []string{"", "bar"},
		resultExpected: []string{
			`{"_msg":"fooERROR bar","_stream":"{}","_time":"1970-01-01T00:00:00.000000001Z","abc":"de","bar":"baz"}`,
			`{"_msg":"fooERROR bar","_stream":"{}","_time":"1970-01-01T00:00:00.000001001Z","abc":"de","bar":"baz"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000002001Z","bar":"fooERROR bar"}`,
			`{"_msg":"abc","_stream":"{}","_time":"1970-01-01T00:00:00.000003001Z","bar":"baz","x":"\u001b[mfoo\u001b[1;31mERROR bar\u001b[10;5H"}`,
		},
	}
	f(o)
}

func TestInsertRow_MarshalUnmarshal(t *testing.T) {
	r := &InsertRow{
		TenantID: TenantID{
			AccountID: 123,
			ProjectID: 456,
		},
		StreamTagsCanonical: "foobar",
		Timestamp:           789,
		Fields: []Field{
			{
				Name:  "x",
				Value: "y",
			},
			{
				Name:  "qwe",
				Value: "rty",
			},
		},
	}
	data := r.Marshal(nil)

	var r2 InsertRow
	tail, err := r2.UnmarshalInplace(data)
	if err != nil {
		t.Fatalf("unexpected error when unmarshaling InsertRow: %s", err)
	}
	if len(tail) > 0 {
		t.Fatalf("unexpected tail left after unmarshaling InsertRow; len(tail)=%d; tail=%X", len(tail), tail)
	}
}

func TestInsertRow_MarshalJSON(t *testing.T) {
	f := func(ts int64, fields []Field, expected string) {
		t.Helper()

		r := InsertRow{
			Timestamp: ts,
			Fields:    fields,
		}
		got := r.AppendJSON(nil)

		if string(got) != expected {
			t.Fatalf("unexpected result\ngot\n%q\nwant\n%q", got, expected)
		}
	}

	// empty fields
	f(0, nil, `{"_time":"1970-01-01T00:00:00Z"}`)

	// non-empty fields
	f(123456789, []Field{
		{
			Name:  "x",
			Value: "y",
		},
		{
			Name:  "qwe",
			Value: "rty",
		},
	}, `{"_time":"1970-01-01T00:00:00.123456789Z","x":"y","qwe":"rty"}`)

	// empty values
	f(123456789, []Field{
		{
			Name:  "x",
			Value: "",
		},
		{
			Name:  "qwe",
			Value: "",
		},
	}, `{"_time":"1970-01-01T00:00:00.123456789Z"}`)

	// empty field name
	f(123456789, []Field{
		{
			Name:  "",
			Value: "y",
		},
	}, `{"_time":"1970-01-01T00:00:00.123456789Z","_msg":"y"}`)

	// escape quotes
	f(123456789, []Field{
		{
			Name:  "x",
			Value: `"y"`,
		},
	}, `{"_time":"1970-01-01T00:00:00.123456789Z","x":"\"y\""}`)
}

func TestLogRowsMustAddRow_ReusePreviousRow(t *testing.T) {
	f := func(rows [][]Field, arenaLenExpected int) {
		t.Helper()

		lr := getLogRows()
		defer putLogRows(lr)

		for i, fields := range rows {
			lr.mustAddRow(streamID{}, int64(i), fields)
		}

		if !reflect.DeepEqual(lr.rows, rows) {
			t.Fatalf("unexpected rows\ngot\n%v\nwant\n%v", lr.rows, rows)
		}
		if arenaLen := len(lr.a.b); arenaLen != arenaLenExpected {
			t.Fatalf("unexpected arena length; got %d; want %d", arenaLen, arenaLenExpected)
		}
	}

	row := []Field{
		{Name: "host", Value: "app-1"},
		{Name: "path", Value: "/users"},
	}

	// identical rows
	f([][]Field{row, row, row}, 19)

	// changed value
	f([][]Field{row, {
		{Name: "host", Value: "app-2"},
		{Name: "path", Value: "/users"},
	}}, 24)

	// a new field in the middle of the row
	f([][]Field{row, {
		{Name: "host", Value: "app-1"},
		{Name: "trace_id", Value: "abc"},
		{Name: "path", Value: "/users"},
	}}, 40)

	// a new field at the end of the row
	f([][]Field{row, {
		{Name: "host", Value: "app-1"},
		{Name: "path", Value: "/users"},
		{Name: "user", Value: "bob"},
	}}, 26)
}

func TestLogRowsNeedFlush_IdenticalRows(t *testing.T) {
	lr := getLogRows()
	defer putLogRows(lr)

	// Identical rows do not grow the arena, so needFlush() must rely on the number of rows.
	fields := []Field{
		{Name: "level", Value: "error"},
		{Name: "_msg", Value: "connection refused"},
	}
	for i := range 1_000_000 {
		lr.mustAddRow(streamID{}, int64(i), fields)
		if lr.needFlush() {
			return
		}
	}
	t.Fatalf("needFlush() must return true for %d identical rows", lr.Len())
}
