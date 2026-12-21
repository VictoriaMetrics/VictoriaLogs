package logstorage

import (
	"testing"
)

func TestMergeQueryCompleteness(t *testing.T) {
	f := func(dst, src, resultExpected QueryCompleteness) {
		t.Helper()

		mergeQueryCompleteness(&dst, &src)
		if dst != resultExpected {
			t.Fatalf("unexpected result; got %d; want %d", dst, resultExpected)
		}
	}

	// NotSet never overrides other values
	f(QueryCompletenessNotSet, QueryCompletenessNotSet, QueryCompletenessNotSet)
	f(QueryCompletenessComplete, QueryCompletenessNotSet, QueryCompletenessComplete)
	f(QueryCompletenessUnknown, QueryCompletenessNotSet, QueryCompletenessUnknown)
	f(QueryCompletenessPartial, QueryCompletenessNotSet, QueryCompletenessPartial)

	// Complete overrides only NotSet
	f(QueryCompletenessNotSet, QueryCompletenessComplete, QueryCompletenessComplete)
	f(QueryCompletenessUnknown, QueryCompletenessComplete, QueryCompletenessUnknown)
	f(QueryCompletenessPartial, QueryCompletenessComplete, QueryCompletenessPartial)

	// Unknown overrides NotSet and Complete
	f(QueryCompletenessNotSet, QueryCompletenessUnknown, QueryCompletenessUnknown)
	f(QueryCompletenessComplete, QueryCompletenessUnknown, QueryCompletenessUnknown)
	f(QueryCompletenessPartial, QueryCompletenessUnknown, QueryCompletenessPartial)

	// Partial overrides everything
	f(QueryCompletenessNotSet, QueryCompletenessPartial, QueryCompletenessPartial)
	f(QueryCompletenessComplete, QueryCompletenessPartial, QueryCompletenessPartial)
	f(QueryCompletenessUnknown, QueryCompletenessPartial, QueryCompletenessPartial)
}
