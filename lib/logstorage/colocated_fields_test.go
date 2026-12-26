package logstorage

import (
	"reflect"
	"testing"
)

func TestParseColocatedFields(t *testing.T) {
	f := func(values []string, groupsExpected [][]string) {
		t.Helper()

		groups, err := ParseColocatedFields(values)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(groups, groupsExpected) {
			t.Fatalf("unexpected groups\ngot\n%q\nwant\n%q", groups, groupsExpected)
		}
	}

	f(nil, nil)
	f([]string{""}, nil)
	f([]string{"a"}, [][]string{{"a"}})
	f([]string{"a^^ b", " c ", ""}, [][]string{{"a", "b"}, {"c"}})
}

func TestParseColocatedFieldsFailure(t *testing.T) {
	f := func(values []string) {
		t.Helper()

		if _, err := ParseColocatedFields(values); err == nil {
			t.Fatalf("expecting non-nil error for %q", values)
		}
	}

	f([]string{"a^^"})
	f([]string{"^^"})
	f([]string{"a^^^^b"})
}

func TestColocatedFieldsGetGroupFor(t *testing.T) {
	f := func(groups [][]string, fieldName string, resultExpected []string) {
		t.Helper()

		cf := newColocatedFields(groups).getGroupFor(fieldName)
		var result []string
		if cf != nil {
			result = getSortedKeys(cf.groupIDs)
			if !reflect.DeepEqual(cf.storedGroupIDs, cf.groupIDs) {
				t.Fatalf("unexpected storedGroupIDs; got %v; want %v", cf.storedGroupIDs, cf.groupIDs)
			}
		}
		if !reflect.DeepEqual(result, resultExpected) {
			t.Fatalf("unexpected result; got %q; want %q", result, resultExpected)
		}
	}

	f([][]string{{"a", "b"}, {"c"}}, "a", []string{"a", "b"})
	f([][]string{{"a", "b"}, {"c"}}, "c", []string{"c"})
	f([][]string{{"a", "b"}, {"c"}}, "x", nil)
	f([][]string{{"a", "b"}, {"b", "c"}, {"d"}}, "a", []string{"a", "b", "c"})
}
