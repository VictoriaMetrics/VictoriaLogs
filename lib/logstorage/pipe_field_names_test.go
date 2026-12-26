package logstorage

import (
	"testing"
)

func TestParsePipeFieldNamesSuccess(t *testing.T) {
	f := func(pipeStr string) {
		t.Helper()
		expectParsePipeSuccess(t, pipeStr)
	}

	f(`field_names`)
	f(`field_names filter foo`)
	f(`field_names as x`)
	f(`field_names filter foo as x`)
}

func TestParsePipeFieldNamesFailure(t *testing.T) {
	f := func(pipeStr string) {
		t.Helper()
		expectParsePipeFailure(t, pipeStr)
	}

	f(`field_names as *`)
	f(`field_names as foo*`)
	f(`field_names(foo)`)
	f(`field_names a b`)
	f(`field_names as`)
	f(`field_names filter`)
}

func TestPipeFieldNames(t *testing.T) {
	f := func(pipeStr string, rows, rowsExpected [][]Field) {
		t.Helper()
		expectPipeResults(t, pipeStr, rows, rowsExpected)
	}

	// single row, result column doesn't clash with original columns
	f("field_names", [][]Field{
		{
			{"_msg", `{"foo":"bar"}`},
			{"a", `test`},
		},
	}, [][]Field{
		{
			{"name", "_msg"},
			{"hits", "1"},
		},
		{
			{"name", "a"},
			{"hits", "1"},
		},
	})

	// single row, result column do clashes with original columns
	f("field_names as x", [][]Field{
		{
			{"a", `test`},
			{"b", "aaa"},
		},
		{
			{"a", `bar`},
		},
		{
			{"a", `bar`},
			{"c", `bar`},
		},
	}, [][]Field{
		{
			{"x", "a"},
			{"hits", "3"},
		},
		{
			{"x", "b"},
			{"hits", "1"},
		},
		{
			{"x", "c"},
			{"hits", "1"},
		},
	})

	// non-empty filter
	f("field_names filter a", [][]Field{
		{
			{"_msg", `{"foo":"bar"}`},
			{"a", `test`},
		},
	}, [][]Field{
		{
			{"name", "a"},
			{"hits", "1"},
		},
	})
}

func TestPipeFieldNamesUpdateNeededFields(t *testing.T) {
	f := func(s string, allowFilters, denyFilters, allowFiltersExpected, denyFiltersExpected string) {
		t.Helper()
		expectPipeNeededFields(t, s, allowFilters, denyFilters, allowFiltersExpected, denyFiltersExpected)
	}

	// all the needed fields
	f("field_names as f1", "*", "", "*", "")

	// all the needed fields, unneeded fields do not intersect with src
	f("field_names as f3", "*", "f1,f2", "*", "")

	// all the needed fields, unneeded fields intersect with src
	f("field_names as f1", "*", "s1,f1,f2", "*", "")

	// needed fields do not intersect with src
	f("field_names as f3", "f1,f2", "", "*", "")

	// needed fields intersect with src
	f("field_names as f1", "s1,f1,f2", "", "*", "")
}

func TestFieldFilterClone(t *testing.T) {
	for _, ignore := range []bool{false, true} {
		filter := newSubstringFilter("AbC", ignore)
		for _, p := range []pipe{
			&pipeFieldNames{resultName: "column", filter: filter},
			&pipeFieldValues{field: "host", filter: filter, limit: 3},
		} {
			q, err := ParseQuery("*")
			if err != nil {
				t.Fatal(err)
			}
			q.pipes = []pipe{p}
			clone := q.Clone(0)
			var got substringFilter
			switch v := clone.pipes[0].(type) {
			case *pipeFieldNames:
				got = v.filter
			case *pipeFieldValues:
				got = v.filter
			}
			if got != filter || got.match("ABC") != ignore || q.String() != clone.String() {
				t.Errorf("%s: cloned filter %+v, want %+v", q, got, filter)
			}
		}
	}
}

func TestFieldNamesIFilterAlias(t *testing.T) {
	q, err := ParseQuery("* | field_names ifilter")
	if err != nil {
		t.Fatal(err)
	}
	if got := q.pipes[0].(*pipeFieldNames).resultName; got != "ifilter" {
		t.Fatalf("unexpected alias %q", got)
	}
}
