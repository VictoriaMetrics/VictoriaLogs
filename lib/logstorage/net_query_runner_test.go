package logstorage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/contextutil"
)

func TestSplitQueryToRemoteAndLocal(t *testing.T) {
	f := func(qStr, remoteQueryExpected, localPipesExpected string) {
		t.Helper()

		q, err := ParseQuery(qStr)
		if err != nil {
			t.Fatalf("cannot parse query: %s", err)
		}

		qStrBefore := q.String()
		qRemote, pipesLocal := splitQueryToRemoteAndLocal(q, nil)
		qStrAfter := q.String()

		if qStrBefore != qStrAfter {
			t.Fatalf("the query unexpectedly changed in splitQueryToRemoteAndLocal()\noriginal query\n%s\nresulting query\n%s", qStrBefore, qStrAfter)
		}

		remoteQuery := qRemote.String()
		if remoteQuery != remoteQueryExpected {
			t.Fatalf("unexpected remote query\ngot\n%s\nwant\n%s", remoteQuery, remoteQueryExpected)
		}

		a := make([]string, len(pipesLocal))
		for i, p := range pipesLocal {
			a[i] = p.String()
		}
		localPipes := strings.Join(a, " | ")
		if localPipes != localPipesExpected {
			t.Fatalf("unexpected local pipes\ngot\n%s\nwant\n%s", localPipes, localPipesExpected)
		}
	}

	f("*", "*", "")
	f(`* | format "foo<bar>" | count() x`, `* | format "foo<bar>" | stats_remote count(*) as x`, `stats_local import_state(x) as x`)
	f(`foo | sort by (_time desc) | limit 30 | keep a, _time`, `foo | sort by (_time desc) limit 30 | fields _time, a`, `sort by (_time desc) limit 30 | fields a, _time`)
	f(`foo | sort by (_time desc) | limit 0 | keep a, _time`, `foo | limit 0 | fields _time, a`, `limit 0 | fields a, _time`)
	f(`foo | sort by (_time desc) | offset 0 | limit 30 | keep a, _time`, `foo | sort by (_time desc) limit 30 | fields _time, a`, `sort by (_time desc) limit 30 | fields a, _time`)
	f(`foo | sort by (_time desc) | offset 10 | limit 30 | keep a, _time`, `foo | sort by (_time desc) limit 40 | fields _time, a`, `sort by (_time desc) offset 10 limit 30 | fields a, _time`)

	f(`foo | blocks_count`, `foo | blocks_count`, `stats sum("blocks_count") as "blocks_count"`)
	f(`foo | blocks_count as x`, `foo | blocks_count as x`, `stats sum(x) as x`)
	f(`foo | block_stats`, `foo | block_stats`, ``)
	f(`foo | collapse_nums`, `foo | collapse_nums`, ``)
	f(`foo | copy a as b`, `foo | copy a as b`, ``)
	f(`foo | decolorize`, `foo | decolorize`, ``)
	f(`foo | delete x`, `foo | delete x`, ``)
	f(`foo | drop_empty_fields`, `foo | drop_empty_fields`, ``)
	f(`foo | extract "foo<bar>baz"`, `foo | extract "foo<bar>baz"`, ``)
	f(`foo | extract_regexp "foo(?P<ip>[^;]+)"`, `foo | extract_regexp "foo(?P<ip>[^;]+)"`, ``)
	f(`foo | facets`, `foo | facets 18446744073709551615`, `stats by (field_name, field_value) sum(hits) as hits | total_stats by (field_name) count(*) as field_values_count | filter field_values_count:<=1000 | delete field_values_count | sort by (hits desc) partition by (field_name) limit 10 | sort by (field_name, hits desc, field_value) | fields field_name, field_value, hits`)
	f(`foo | field_names`, `foo | field_names`, `stats by (name) sum(hits) as hits`)
	f(`foo | field_names as hits`, `foo | field_names as hitss`, `stats by (hitss) sum(hits) as hits | rename hitss as hits`)
	f(`foo | field_values x`, `foo | field_values x`, `field_values_local x`)
	f(`foo | fields x, y`, `foo | fields x, y`, ``)
	f(`foo | filter a:b`, `foo a:b`, ``)
	f(`foo | first 10 by (x)`, `foo | sort by (x) limit 10`, `sort by (x) limit 10`)
	f(`foo | format "x<y>"`, `foo | format "x<y>"`, ``)
	f(`foo | generate_sequence 10`, `foo | delete *`, `generate_sequence 10`)
	f(`foo | join by (x) (bar)`, `foo`, `join by (x) (bar)`)
	f(`foo | json_array_concat`, `foo | json_array_concat`, ``)
	f(`foo | json_array_len (x) y`, `foo | json_array_len(x) as y`, ``)
	f(`foo | hash(x) as y`, `foo | hash(x) as y`, ``)
	f(`foo | last 10 by (x)`, `foo | sort by (x) desc limit 10`, `sort by (x) desc limit 10`)
	f(`foo | len(x) as y`, `foo | len(x) as y`, ``)
	f(`foo | limit 10`, `foo | limit 10`, `limit 10`)
	f(`foo | math x+y as z`, `foo | math (x + y) as z`, ``)
	f(`foo | offset 10`, `foo`, `offset 10`)
	f(`foo | pack_json`, `foo | pack_json`, ``)
	f(`foo | pack_logfmt`, `foo | pack_logfmt`, ``)
	f(`foo | query_stats`, `foo | query_stats`, `query_stats_local`)
	f(`foo | rename x as y`, `foo | rename x as y`, ``)
	f(`foo | replace ("x", "y")`, `foo | replace (x, y)`, ``)
	f(`foo | replace_regexp ("x", "y")`, `foo | replace_regexp (x, y)`, ``)
	f(`foo | running_stats by (x) sum(y) as z`, `foo | delete z`, `running_stats by (x) sum(y) as z`)
	f(`foo | sample 10`, `foo | sample 10`, ``)
	f(`foo | split ","`, `foo | split ","`, ``)
	f(`foo | stats by (x) count() as y`, `foo | stats_remote by (x) count(*) as y`, `stats_local by (x) import_state(y) as y`)
	f(`foo | stats by (x,a) count() as y, sum(q) as b`, `foo | stats_remote by (x, a) count(*) as y, sum(q) as b`, `stats_local by (x, a) import_state(y) as y, import_state(b) as b`)
	f(`foo | stream_context before 10 after 3`, `foo`, `stream_context before 10 after 3`)
	f(`foo | time_add 1h`, `foo | time_add 1h`, ``)
	f(`foo | top 10 by (x)`, `foo | stats by (x) count(*) as hits`, `stats by (x) sum(hits) as hits | first 10 by (hits desc, x) | fields x, hits`)
	f(`foo | top 10 by (x) rank`, `foo | stats by (x) count(*) as hits`, `stats by (x) sum(hits) as hits | first 10 by (hits desc, x) rank | fields x, hits, rank`)
	f(`foo | top 10 by (x) rank as y`, `foo | stats by (x) count(*) as hits`, `stats by (x) sum(hits) as hits | first 10 by (hits desc, x) rank as y | fields x, hits, y`)
	f(`foo | total_stats by (x) sum(y) as z`, `foo | delete z`, `total_stats by (x) sum(y) as z`)
	f(`foo | union (bar)`, `foo`, `union (bar)`)
	f(`foo | uniq by (x)`, `foo | uniq by (x)`, `uniq by (x)`)
	f(`foo | uniq by (x) limit 3`, `foo | uniq by (x) limit 3`, `uniq by (x) limit 3`)
	f(`foo | uniq by (x) hits`, `foo | uniq by (x) with hits`, `uniq_local by (x) limit 0`)
	f(`foo | uniq by (x) hits limit 5`, `foo | uniq by (x) with hits limit 5`, `uniq_local by (x) limit 5`)
	f(`foo | unpack_json`, `foo | unpack_json`, ``)
	f(`foo | unpack_logfmt`, `foo | unpack_logfmt`, ``)
	f(`foo | unpack_syslog`, `foo | unpack_syslog`, ``)
	f(`foo | unpack_words`, `foo | unpack_words`, ``)
	f(`foo | unroll by (x)`, `foo | unroll by (x)`, ``)

	// Special cases with 'offset 0'
	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/620#issuecomment-3276624504
	f(`foo | offset 0`, `foo`, ``)
	f(`foo | offset 0 | limit 10`, `foo | limit 10`, `limit 10`)

	f(`foo | offset 5 | limit 10`, `foo | limit 15`, `limit 15 | offset 5`)
	f(`foo | limit 35 | offset 10 | offset 20 | limit 7`, `foo | limit 35`, `limit 35 | offset 30`)

	// Make sure the options(..) is correctly propagated to both local and remote parts of the query
	f(`options(concurrency=10) foo | join by (x) (bar:in(a | keep x))`, `options(concurrency=10) foo`, `join by (x) (options(concurrency=10) bar:in(options(concurrency=10) a | fields x))`)
	f(`options(parallel_readers=10) foo | join by (x) (bar:in(options(parallel_readers=1) a | keep x))`, `options(parallel_readers=10) foo`, `join by (x) (options(parallel_readers=10) bar:in(options(parallel_readers=1) a | fields x))`)
	f(`options(ignore_global_time_filter=true) foo | join by (x) (bar:in(a | keep x))`, `options(ignore_global_time_filter=true) foo`, `join by (x) (options(ignore_global_time_filter=true) bar:in(options(ignore_global_time_filter=true) a | fields x))`)
	f(`options(allow_partial_response=true) foo | join by (x) (bar:in(a | keep x))`, `options(allow_partial_response=true) foo`, `join by (x) (options(allow_partial_response=true) bar:in(options(allow_partial_response=true) a | fields x))`)
	f(`options(time_offset=7d) foo | join by (x) (bar:in(a | keep x))`, `options(time_offset=7d) foo`, `join by (x) (options(time_offset=7d) bar:in(options(time_offset=7d) a | fields x))`)
	f(`options(global_filter=(_time:5m)) foo | join by (x) (bar:in(a | keep x))`, `options(global_filter=(_time:5m)) foo`, `join by (x) (options(global_filter=(_time:5m)) bar:in(options(global_filter=(_time:5m)) a | fields x))`)
}

func TestSplitQueryToRemoteAndLocalColocated(t *testing.T) {
	f := func(colocatedFields [][]string, qStr, remoteQueryExpected, localPipesExpected string) {
		t.Helper()

		q, err := ParseQuery(qStr)
		if err != nil {
			t.Fatalf("cannot parse query: %s", err)
		}

		qRemote, pipesLocal := splitQueryToRemoteAndLocal(q, newColocatedFields(colocatedFields))

		remoteQuery := qRemote.String()
		if remoteQuery != remoteQueryExpected {
			t.Fatalf("unexpected remote query\ngot\n%s\nwant\n%s", remoteQuery, remoteQueryExpected)
		}

		a := make([]string, len(pipesLocal))
		for i, p := range pipesLocal {
			a[i] = p.String()
		}
		localPipes := strings.Join(a, " | ")
		if localPipes != localPipesExpected {
			t.Fatalf("unexpected local pipes\ngot\n%s\nwant\n%s", localPipes, localPipesExpected)
		}
	}

	cf := [][]string{{"a", "b"}}
	cfStream := [][]string{{"_stream_id"}}

	f(cf, `foo | stats by (a) count() as c`, `foo | stats by (a) count(*) as c`, ``)
	f(cf, `foo | stats by (a, _time:1h) count() as c`, `foo | stats by (a, _time:1h) count(*) as c`, ``)
	f(cf, `foo | stats by (a:10) count() as c`, `foo | stats_remote by (a:10) count(*) as c`, `stats_local by (a:10) import_state(c) as c`)
	f(cf, `foo | stats by (x) count() as c`, `foo | stats_remote by (x) count(*) as c`, `stats_local by (x) import_state(c) as c`)
	f(cf, `foo | stats by (a) count() as c | stats count() as n`, `foo | stats by (a) count(*) as c | stats_remote count(*) as n`, `stats_local import_state(n) as n`)
	f(cf, `foo | stats by (a) count() as c | filter c:>5 | sort by (c desc) | limit 10`, `foo | stats by (a) count(*) as c | filter c:>5 | sort by (c desc) limit 10`, `sort by (c desc) limit 10`)
	f(cf, `foo | stats by (a) count() as c | stats by (c) count() as n`, `foo | stats by (a) count(*) as c | stats_remote by (c) count(*) as n`, `stats_local by (c) import_state(n) as n`)
	f(cf, `foo | uniq by (a)`, `foo | uniq by (a)`, ``)
	f(cf, `foo | uniq by (a, x) with hits`, `foo | uniq by (a, x) with hits`, ``)
	f(cf, `foo | uniq by (a) limit 5`, `foo | uniq by (a) limit 5`, `limit 5`)
	f(cf, `foo | uniq by (a) with hits limit 5`, `foo | uniq by (a) with hits limit 5`, `uniq_local by (a) limit 5`)
	f(cf, `foo | field_values a`, `foo | field_values a`, ``)
	f(cf, `foo | field_values a limit 5`, `foo | field_values a limit 5`, `field_values_local a limit 5`)
	f(cf, `foo | top 5 by (a)`, `foo | stats by (a) count(*) as hits`, `first 5 by (hits desc, a) | fields a, hits`)
	f(cf, `foo | top 5 by (a, x) rank`, `foo | stats by (a, x) count(*) as hits`, `first 5 by (hits desc, a, x) rank | fields a, x, hits, rank`)
	f(cf, `foo | top 5 by (x)`, `foo | stats by (x) count(*) as hits`, `stats by (x) sum(hits) as hits | first 5 by (hits desc, x) | fields x, hits`)
	f(cf, `foo | join by (a) (bar | uniq by (a)) inner`, `foo | join by (a) (bar | uniq by (a)) inner`, ``)
	f(cf, `foo | join by (a) (bar | uniq by (a)) prefix "p_" | stats by (a) count() as c`, `foo | join by (a) (bar | uniq by (a)) prefix p_ | stats by (a) count(*) as c`, ``)
	f(cf, `foo | join by (b) (bar | uniq by (a) | rename a as b)`, `foo | join by (b) (bar | uniq by (a) | rename a as b)`, ``)
	f(cf, `foo | join by (a) (bar | uniq by (x) | rename x as a)`, `foo`, `join by (a) (bar | uniq by (x) | rename x as a)`)
	f(cf, `foo | join by (x) (bar)`, `foo`, `join by (x) (bar)`)
	f(cf, `foo | join by (a) (bar | stats count() as n | fields a, n)`, `foo`, `join by (a) (bar | stats count(*) as n | fields a, n)`)
	f(cf, `foo | running_stats by (a) sum(x) as y`, `foo | delete y`, `running_stats by (a) sum(x) as y`)
	f(cf, `foo | running_stats by (a) sum(x) as y | filter y:>10 | stats count() as c`, `foo | running_stats by (a) sum(x) as y | filter y:>10 | stats_remote count(*) as c`, `stats_local import_state(c) as c`)
	f(cf, `foo | running_stats by (a) sum(x) as y | limit 10 | stats count() as c`, `foo | fields a`, `running_stats by (a) sum(x) as y | limit 10 | stats count(*) as c`)
	f(cf, `foo | total_stats by (a) sum(x) as y | sort by (y) | limit 5`, `foo | total_stats by (a) sum(x) as y | sort by (y) limit 5`, `sort by (y) limit 5`)
	f(cf, `foo | total_stats by (a) sum(x) as y | stats by (a) count() as c`, `foo | total_stats by (a) sum(x) as y | stats by (a) count(*) as c`, ``)
	f(cf, `foo | running_stats by (x) sum(y) as z`, `foo | delete z`, `running_stats by (x) sum(y) as z`)
	f(cf, `foo | stream_context after 10`, `foo`, `stream_context after 10`)
	f(cf, `foo | copy x as a | stats by (a) count() as c`, `foo | copy x as a | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | rename a as x | stats by (x) count() as c`, `foo | rename a as x | stats by (x) count(*) as c`, ``)
	f(cf, `foo | rename a* as x* | stats by (x) count() as c`, `foo | rename a* as x* | stats by (x) count(*) as c`, ``)
	f(cf, `foo | fields x | stats by (a) count() as c`, `foo | fields x | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | fields a, x | stats by (a) count() as c`, `foo | fields a, x | stats by (a) count(*) as c`, ``)
	f(cf, `foo | delete a | stats by (a) count() as c`, `foo | delete a | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | math x+1 as a | stats by (a) count() as c`, `foo | math (x + 1) as a | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | format "<x>" as a | stats by (a) count() as c`, `foo | format "<x>" as a | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | extract "<a> " from x | stats by (a) count() as c`, `foo | extract "<a> " from x | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | unpack_json | stats by (a) count() as c`, `foo | unpack_json | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | unpack_json result_prefix "p_" | stats by (a) count() as c`, `foo | unpack_json result_prefix p_ | stats by (a) count(*) as c`, ``)
	f(cf, `foo | unpack_json fields (x) | stats by (a) count() as c`, `foo | unpack_json fields (x) | stats by (a) count(*) as c`, ``)
	f(cf, `foo | unroll by (a) | stats by (a) count() as c`, `foo | unroll by (a) | stats_remote by (a) count(*) as c`, `stats_local by (a) import_state(c) as c`)
	f(cf, `foo | len(x) as y | filter y:>3 | stats by (a) count() as c`, `foo | len(x) as y | filter y:>3 | stats by (a) count(*) as c`, ``)
	f(cfStream, `foo | stream_context after 10`, `foo | stream_context after 10`, ``)
	f(cfStream, `foo | stats by (_stream_id) count() as c`, `foo | stats by (_stream_id) count(*) as c`, ``)
}

func TestNetQueryRunnerQueryMemory(t *testing.T) {
	// This test changes the global query memory limiter, so it must not run in parallel.
	ml := getQueryMemoryLimiter()
	origMaxSize := ml.MaxSize
	defer func() {
		ml.MaxSize = origMaxSize
	}()

	// runNetQuery returns the rows for the join subquery.
	runNetQuery := func(_ *QueryContext, writeBlock WriteDataBlockFunc) error {
		for i := range 20 {
			values := make([]string, 2000)
			for j := range values {
				values[j] = fmt.Sprintf("%0100d", i*len(values)+j)
			}
			var db DataBlock
			db.SetColumns([]BlockColumn{{Name: "x", Values: values}})
			writeBlock(0, &db)
		}
		return nil
	}

	f := func(maxSize uint64) (uint64, error) {
		t.Helper()

		ml.MaxSize = maxSize

		var usageAtSearch uint64
		netSearch := func(_ <-chan struct{}, _ *Query, _ WriteDataBlockFunc) error {
			usageAtSearch = ml.getUsage()
			return nil
		}

		q := mustParseQuery("* | join by (x) (*)")
		qctx := newTestQueryContext(nil, q)
		nqr := NewNetQueryRunner(qctx, runNetQuery, func(_ uint, _ *DataBlock) {})
		err := nqr.Run(context.Background(), 1, netSearch)

		if n := ml.getUsage(); n != 0 {
			t.Fatalf("unexpected query memory usage after Run; got %d bytes; want 0", n)
		}
		return usageAtSearch, err
	}

	// The join rows must stay reserved while the query runs.
	usageAtSearch, err := f(origMaxSize)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if usageAtSearch <= queryMemoryChunkSize {
		t.Fatalf("the join rows must reserve more than %d bytes; got %d bytes", queryMemoryChunkSize, usageAtSearch)
	}

	// The join rows don't fit the limit.
	_, err = f(queryMemoryChunkSize)
	if err == nil || !strings.Contains(err.Error(), "not enough memory:") {
		t.Fatalf("unexpected error; got %v; want the query memory limit error", err)
	}
}

func TestNetQueryRunnerColocatedFields(t *testing.T) {
	f := func(colocatedFields [][]string, qStr, remoteQueryExpected string) {
		t.Helper()

		runNetQuery := func(_ *QueryContext, writeBlock WriteDataBlockFunc) error {
			var db DataBlock
			db.SetColumns([]BlockColumn{{Name: "x", Values: []string{"v1", "v2"}}})
			writeBlock(0, &db)
			return nil
		}

		var remoteQuery string
		netSearch := func(_ <-chan struct{}, q *Query, _ WriteDataBlockFunc) error {
			remoteQuery = q.String()
			return nil
		}

		q := mustParseQuery(qStr)
		qctx := newTestQueryContext(nil, q)
		nqr := NewNetQueryRunner(qctx, runNetQuery, func(_ uint, _ *DataBlock) {})
		nqr.SetColocatedFields(colocatedFields, func(_ context.Context, _, _ int64) ([][]string, error) { return nil, nil }, false)
		if err := nqr.Run(context.Background(), 1, netSearch); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if remoteQuery != remoteQueryExpected {
			t.Fatalf("unexpected remote query\ngot\n%s\nwant\n%s", remoteQuery, remoteQueryExpected)
		}
	}

	cf := [][]string{{"a", "b"}}

	// subqueries, which can be executed at storage nodes
	f(cf, `b:in(error | uniq by (a))`, `b:in(error | uniq by (a))`)
	f(cf, `b:in(error | keep a)`, `b:in(error | fields a)`)
	f(cf, `b:in(error | stats by (a) count() c | filter c:>5 | keep a)`, `b:in(error | stats by (a) count(*) as c | filter c:>5 | fields a)`)
	f(cf, `b:in(a:in(error | uniq by (a)) | uniq by (a))`, `b:in(a:in(error | uniq by (a)) | uniq by (a))`)
	f(cf, `* | filter b:in(error | uniq by (a)) | count()`, `b:in(error | uniq by (a)) | stats_remote count(*) as "count(*)"`)
	f(cf, `!b:in(error | uniq by (a))`, `!b:in(error | uniq by (a))`)
	f(cf, `b:in(error | uniq by (a) with hits | fields a)`, `b:in(error | uniq by (a) with hits | fields a)`)
	f(cf, `b:in(error | rename a as x | fields x)`, `b:in(error | rename a as x | fields x)`)
	f(cf, `b:in(error | join by (a) (warn | uniq by (a)) inner | uniq by (a))`, `b:in(error | join by (a) (warn | uniq by (a)) inner | uniq by (a))`)
	f(cf, `* | copy a as c | filter c:in(error | uniq by (a))`, `* | copy a as c | filter c:in(error | uniq by (a))`)
	f([][]string{{"a", "b"}, {"b", "c"}}, `c:in(error | uniq by (a))`, `c:in(error | uniq by (a))`)
	f([][]string{{"a"}, {"b"}}, `b:in(error | uniq by (a))`, `b:in(v1,v2)`)

	// subqueries, which must be executed locally
	f(nil, `b:in(error | uniq by (a))`, `b:in(v1,v2)`)
	f(cf, `c:in(error | uniq by (c))`, `c:in(v1,v2)`)
	f(cf, `b:in(error | uniq by (c))`, `b:in(v1,v2)`)
	f(cf, `b:in(error | uniq by (a) limit 10)`, `b:in(v1,v2)`)
	f(cf, `b:in(error | sort by (_time) | limit 10 | keep a)`, `b:in(v1,v2)`)
	f(cf, `b:in(error | rename c as a | keep a)`, `b:in(v1,v2)`)
	f(cf, `b:in(error | stats by (c) count() a | keep a)`, `b:in(v1,v2)`)
	f(cf, `b:in(c:in(x | uniq by (c)) | uniq by (a))`, `b:in(v1,v2)`)
	f(cf, `b:contains_any(error | uniq by (a))`, `b:contains_any(v1,v2)`)
	f(cf, `a*:in(error | uniq by (a))`, `a*:in(v1,v2)`)
	f(cf, `* | copy c as a | filter a:in(error | uniq by (a))`, `* | copy c as a | filter a:in(v1,v2)`)
	f(cf, `* | stats by (c) count() as a | filter a:in(error | uniq by (a))`, `* | stats_remote by (c) count(*) as a`)
	f(cf, `b:in(error | join by (c) (warn | uniq by (c)) inner | uniq by (a))`, `b:in(v1,v2)`)
	f(cf, `_stream_id:in(error | uniq by (_stream_id))`, `_stream_id:in()`)
	f([][]string{{"_stream_id"}}, `_stream_id:in(error | uniq by (_stream_id))`, `_stream_id:in(error | uniq by (_stream_id))`)
}

func TestNetQueryRunnerPlacements(t *testing.T) {
	f := func(qStr string, groups, nodesPlacements [][]string, placementsErr error, requireRouting bool, remoteQueriesExpected []string, timeRangeExpected string) {
		t.Helper()

		runNetQuery := func(_ *QueryContext, writeBlock WriteDataBlockFunc) error {
			var db DataBlock
			db.SetColumns([]BlockColumn{{Name: "x", Values: []string{"v1", "v2"}}})
			writeBlock(0, &db)
			return nil
		}

		var timeRange string
		getPlacements := func(_ context.Context, start, end int64) ([][]string, error) {
			timeRange = fmt.Sprintf("[%d,%d]", start, end)
			return nodesPlacements, placementsErr
		}

		var remoteQueriesLock sync.Mutex
		var remoteQueries []string
		netSearch := func(_ <-chan struct{}, q *Query, _ WriteDataBlockFunc) error {
			remoteQueriesLock.Lock()
			remoteQueries = append(remoteQueries, q.String())
			remoteQueriesLock.Unlock()
			return nil
		}

		q := mustParseQuery(qStr)
		qctx := newTestQueryContext(nil, q)
		nqr := NewNetQueryRunner(qctx, runNetQuery, func(_ uint, _ *DataBlock) {})
		nqr.SetColocatedFields(groups, getPlacements, requireRouting)
		if err := nqr.Run(context.Background(), 1, netSearch); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		slices.Sort(remoteQueries)
		if !reflect.DeepEqual(remoteQueries, remoteQueriesExpected) {
			t.Fatalf("unexpected remote queries\ngot\n%q\nwant\n%q", remoteQueries, remoteQueriesExpected)
		}
		if timeRange != timeRangeExpected {
			t.Fatalf("unexpected time range\ngot\n%s\nwant\n%s", timeRange, timeRangeExpected)
		}
	}

	allTime := fmt.Sprintf("[%d,%d]", int64(math.MinInt64), int64(math.MaxInt64))
	ab := [][]string{{"a", "b"}}
	statsColocated := []string{`foo | stats by (a) count(*) as c`}
	statsRemote := []string{`foo | stats_remote by (a) count(*) as c`}

	// logs spread by routing field
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0"}, {"a@1/2#1"}}, nil, true, statsColocated, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"b@1/3#0", "x,b@1/3#0"}, nil, {"b@1/3#2"}}, nil, true, statsColocated, allTime)
	f(`_time:[2026-01-01T00:00:00Z, 2026-01-02T00:00:00Z) b:in(_time:[2025-12-31T00:00:00Z, 2026-01-01T00:00:00Z) error | uniq by (a))`, ab, [][]string{{"a@1/1#0"}}, nil, false,
		[]string{`_time:[2026-01-01T00:00:00Z,2026-01-02T00:00:00Z) b:in(_time:[2025-12-31T00:00:00Z,2026-01-01T00:00:00Z) error | uniq by (a))`},
		`[1767139200000000000,1767311999999999999]`)

	// the logs moved together with their placement to another node
	f(`foo | stats by (a) count() as c`, ab, [][]string{{}, {"a@1/2#0", "a@1/2#1"}}, nil, true, statsColocated, allTime)

	// logs weren't spread by the inserting node
	f(`foo | stats by (a) count() as c`, ab, [][]string{{""}, {""}}, nil, false, statsColocated, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{""}, {""}}, nil, true, statsRemote, allTime)

	// the routing field isn't colocated
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"c@1/2#0"}, {"c@1/2#1"}}, nil, false, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"@1/2#0"}, {"@1/2#1"}}, nil, false, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, [][]string{{"a"}, {"c"}}, [][]string{{"c@1/2#0"}, {"c@1/2#1"}}, nil, false, statsRemote, allTime)

	// only the class of logs rerouted from the first node to the second node is processed in the usual way
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0"}, {"a@1/2#1", "a@1/2#0"}}, nil, true, []string{
		`foo !_placement_classes("a^^b",2,0) | stats by (a) count(*) as c`,
		`foo _placement_classes("a^^b",2,0) | stats_remote by (a) count(*) as c`,
	}, allTime)
	f(`b:in(error | uniq by (a))`, ab, [][]string{{"a@1/2#0"}, {"a@1/2#1", "a@1/2#0"}}, nil, true, []string{
		`b:in(error | uniq by (a)) !_placement_classes("a^^b",2,0)`,
		`b:in(v1,v2) _placement_classes("a^^b",2,0)`,
	}, allTime)

	// all the logs may be stored at multiple storage nodes
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0", "a@1/2#1"}, {"a@1/2#1", "a@1/2#0"}}, nil, true, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0", "a@1/3#0"}, {"a@1/2#1", "a@1/3#1"}, {"a@1/3#2"}}, nil, true, []string{
		`foo !_placement_classes("a^^b",6,2,3,4,5) | stats by (a) count(*) as c`,
		`foo _placement_classes("a^^b",6,2,3,4,5) | stats_remote by (a) count(*) as c`,
	}, allTime)

	// the query reads only the logs, which may be stored at multiple storage nodes
	f(`_placement_classes("a^^b",2,0) foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0"}, {"a@1/2#1", "a@1/2#0"}}, nil, true,
		[]string{`_placement_classes("a^^b",2,0) foo | stats_remote by (a) count(*) as c`}, allTime)

	// logs may be spread in unknown ways
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0"}, {"a@0123456789abcdef#1"}}, nil, false, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0"}, {"b@1/2#1"}}, nil, false, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0", ""}}, nil, false, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, ab, [][]string{{"a@1/2#0"}, {PlacementUnknown}}, nil, false, statsRemote, allTime)
	f(`foo | stats by (a) count() as c`, ab, nil, fmt.Errorf("the node is unavailable"), false, statsRemote, allTime)
	f(`b:in(error | uniq by (a))`, ab, [][]string{{"a@1/2#0"}, {PlacementUnknown}}, nil, false, []string{`b:in(v1,v2)`}, allTime)

	// colocated fields do not change the query
	f(`foo | stats by (x) count() as c`, ab, [][]string{{"a@1/2#0"}, {PlacementUnknown}}, nil, false, []string{`foo | stats_remote by (x) count(*) as c`}, ``)
}

func TestIsQueryChangedByColocatedFields(t *testing.T) {
	cf := newColocatedFields([][]string{{"a", "b"}})

	f := func(qStr string, resultExpected bool) {
		t.Helper()

		q := mustParseQuery(qStr)
		qStrOrig := q.String()
		if result := isQueryChangedByColocatedFields(q, cf); result != resultExpected {
			t.Fatalf("unexpected result for %s; got %v; want %v", qStr, result, resultExpected)
		}
		if s := q.String(); s != qStrOrig {
			t.Fatalf("the query must not be changed\ngot\n%s\nwant\n%s", s, qStrOrig)
		}
	}

	f(`*`, false)
	f(`a:in(x, y, z) | count()`, false)
	f(`options(concurrency=2) a:in(x, y) | stats by (x) count()`, false)
	f(`foo | stats by (a) count()`, true)
	f(`foo | uniq by (b)`, true)
	f(`foo | stats by (a) count() | sort by (a)`, true)
	f(`a:in(foo | fields a) | count()`, true)
	f(`foo | filter b:in(bar | fields b) | count()`, true)
	f(`foo | join by (a) (bar | fields a)`, true)
}

func TestNetQueryRunnerPlacementsChanged(t *testing.T) {
	f := func(qStr string, placementsAfter [][]string, placementsAfterErr error, remoteQueriesExpected []string, isErrorExpected bool) {
		t.Helper()

		runNetQuery := func(_ *QueryContext, _ WriteDataBlockFunc) error {
			return nil
		}

		calls := 0
		getPlacements := func(_ context.Context, _, _ int64) ([][]string, error) {
			calls++
			if calls == 1 {
				return [][]string{{"a@1/2#0"}, {"a@1/2#1"}}, nil
			}
			return placementsAfter, placementsAfterErr
		}

		var remoteQueries []string
		netSearch := func(_ <-chan struct{}, q *Query, writeBlock WriteDataBlockFunc) error {
			remoteQueries = append(remoteQueries, q.String())
			if !strings.Contains(q.String(), "stats_remote") {
				var db DataBlock
				db.SetColumns([]BlockColumn{{Name: "a", Values: []string{"v1"}}})
				writeBlock(0, &db)
			}
			return nil
		}

		q := mustParseQuery(qStr)
		qctx := newTestQueryContext(nil, q)
		nqr := NewNetQueryRunner(qctx, runNetQuery, func(_ uint, _ *DataBlock) {})
		nqr.SetColocatedFields([][]string{{"a"}}, getPlacements, true)
		err := nqr.Run(context.Background(), 1, netSearch)
		if isErrorExpected != (err != nil) {
			t.Fatalf("unexpected error: %v; isErrorExpected=%v", err, isErrorExpected)
		}
		if err != nil && !errors.Is(err, errPlacementsChanged) {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(remoteQueries, remoteQueriesExpected) {
			t.Fatalf("unexpected remote queries\ngot\n%q\nwant\n%q", remoteQueries, remoteQueriesExpected)
		}
	}

	rerouted := [][]string{{"a@1/2#0"}, {"a@1/2#1", "a@1/2#0"}}
	const qStats = `foo | stats by (a) count() as c`
	const qStatsTotal = `foo | stats by (a) count() as c | stats count() as n`
	const statsTotalColocated = `foo | stats by (a) count(*) as c | stats_remote count(*) as n`
	const statsTotalRemote = `foo | stats_remote by (a) count(*) as c`

	// placements didn't change
	f(qStats, [][]string{{"a@1/2#0"}, {"a@1/2#1"}}, nil, []string{`foo | stats by (a) count(*) as c`}, false)
	f(qStats, [][]string{{}, {"a@1/2#1"}}, nil, []string{`foo | stats by (a) count(*) as c`}, false)

	// placements changed before writing the results, so the query is executed again in the usual way
	f(qStatsTotal, rerouted, nil, []string{statsTotalColocated, statsTotalRemote}, false)
	f(qStatsTotal, nil, fmt.Errorf("unavailable"), []string{statsTotalColocated, statsTotalRemote}, false)

	// placements changed after writing the results
	f(qStats, rerouted, nil, []string{`foo | stats by (a) count(*) as c`}, true)
}

func TestNetQueryRunnerSplitPlacementClasses(t *testing.T) {
	const nodesCount = 3
	tenantID := TenantID{AccountID: 0, ProjectID: 0}
	baseTimestamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	type nodeRows struct {
		placement string
		rows      [][]Field
		ts        []int64
	}

	addRows := func(s *Storage, nrs []nodeRows) {
		for _, nr := range nrs {
			lr := GetLogRows(nil, nil, nil, nil, "", nr.placement)
			for i, fields := range nr.rows {
				lr.mustAdd(tenantID, nr.ts[i], fields)
			}
			s.MustAddRows(lr)
			PutLogRows(lr)
		}
		s.DebugFlush()
	}

	f := func(rerouteClass uint64, rerouteNode int) {
		t.Helper()

		single := MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 100 * 365 * 24 * time.Hour})
		defer single.MustClose()
		nodes := make([]*Storage, nodesCount)
		for i := range nodes {
			nodes[i] = MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 100 * 365 * 24 * time.Hour})
			defer nodes[i].MustClose()
		}

		elems := GetPlacementElements("trace_id", nodesCount)
		perNode := make([][]nodeRows, nodesCount)
		var all nodeRows
		add := func(nodeIdx int, class uint64, fields []Field, ts int64) {
			placement := elems[class]
			nrs := perNode[nodeIdx]
			if len(nrs) == 0 || nrs[len(nrs)-1].placement != placement {
				nrs = append(nrs, nodeRows{placement: placement})
			}
			nrs[len(nrs)-1].rows = append(nrs[len(nrs)-1].rows, fields)
			nrs[len(nrs)-1].ts = append(nrs[len(nrs)-1].ts, ts)
			perNode[nodeIdx] = nrs
			all.rows = append(all.rows, fields)
			all.ts = append(all.ts, ts)
		}
		for i := range 90 {
			traceID := fmt.Sprintf("trace-%d", i)
			class := GetPlacementClass(traceID, nodesCount)
			ts := baseTimestamp + int64(i)*1e9
			for j := range 3 {
				fields := []Field{
					{Name: "trace_id", Value: traceID},
					{Name: "err", Value: fmt.Sprintf("%d", (i+j)%5/4)},
				}
				nodeIdx := int(class)
				if rerouteNode >= 0 && class == rerouteClass && i%2 == 0 && j == 2 {
					nodeIdx = rerouteNode
				}
				add(nodeIdx, class, fields, ts+int64(j)*1e6)
			}
			add(int(class), class, []Field{
				{Name: "trace_id_idx", Value: traceID},
				{Name: "d", Value: fmt.Sprintf("%d", i%4)},
			}, ts)
		}
		addRows(single, []nodeRows{all})
		for i, s := range nodes {
			addRows(s, perNode[i])
		}

		var remoteQueriesLock sync.Mutex
		var remoteQueries []string
		netSearch := func(stopCh <-chan struct{}, q *Query, writeBlock WriteDataBlockFunc) error {
			remoteQueriesLock.Lock()
			remoteQueries = append(remoteQueries, q.String())
			remoteQueriesLock.Unlock()

			ctx, cancel := contextutil.NewStopChanContext(stopCh)
			defer cancel()
			var wg sync.WaitGroup
			errs := make([]error, len(nodes))
			for i, s := range nodes {
				wg.Go(func() {
					qNode, err := ParseQueryAtTimestamp(q.String(), q.GetTimestamp())
					if err != nil {
						errs[i] = err
						return
					}
					var mu sync.Mutex
					qctx := NewQueryContext(ctx, &QueryStats{}, []TenantID{tenantID}, qNode, false, nil)
					errs[i] = s.RunQuery(qctx, func(_ uint, db *DataBlock) {
						mu.Lock()
						writeBlock(uint(i), db)
						mu.Unlock()
					})
				})
			}
			wg.Wait()
			return errors.Join(errs...)
		}
		getPlacements := func(ctx context.Context, start, end int64) ([][]string, error) {
			result := make([][]string, len(nodes))
			for i, s := range nodes {
				placements, err := s.GetPlacements(ctx, start, end)
				if err != nil {
					return nil, err
				}
				result[i] = placements
			}
			return result, nil
		}
		var runNetQuery RunNetQueryFunc
		runNetQuery = func(qctx *QueryContext, writeBlock WriteDataBlockFunc) error {
			nqr := NewNetQueryRunner(qctx, runNetQuery, writeBlock)
			nqr.SetColocatedFields([][]string{{"trace_id", "trace_id_idx"}}, getPlacements, true)
			return nqr.Run(qctx.Context, 2, netSearch)
		}

		collectRows := func(run func(qctx *QueryContext, writeBlock WriteDataBlockFunc) error, qStr string) []string {
			var rowsLock sync.Mutex
			var rows []string
			q := mustParseQuery(qStr)
			qctx := NewQueryContext(context.Background(), &QueryStats{}, []TenantID{tenantID}, q, false, nil)
			err := run(qctx, func(_ uint, db *DataBlock) {
				columns := db.GetColumns(true)
				rowsLock.Lock()
				defer rowsLock.Unlock()
				for i := range db.RowsCount() {
					var a []string
					for _, c := range columns {
						a = append(a, c.Name+"="+c.Values[i])
					}
					rows = append(rows, strings.Join(a, ","))
				}
			})
			if err != nil {
				t.Fatalf("unexpected error for %s: %s", qStr, err)
			}
			slices.Sort(rows)
			return rows
		}

		for _, qStr := range []string{
			`trace_id:* | stats by (trace_id) count() as c`,
			`trace_id:* | stats by (trace_id) count() as c | stats count() as traces, sum(c) as spans`,
			`trace_id:* | stats by (trace_id) count() as c | stats by (c) count() as traces`,
			`trace_id_idx:in(err:=1 | uniq by (trace_id)) | stats by (d) count() as n`,
			`trace_id_idx:in(err:=1 | uniq by (trace_id)) | stats by (d) count() as n, count() if (trace_id_idx:in(err:=0 | uniq by (trace_id))) as m`,
			`trace_id:* | uniq by (trace_id) | stats count() as n`,
			`trace_id_idx:in(err:=1 | uniq by (trace_id)) | stats count() as n`,
			`trace_id:* err:in(trace_id:=trace-1 | uniq by (err)) | stats by (trace_id) count() as c`,
			`trace_id_idx:* | join by (trace_id_idx) (err:=1 | uniq by (trace_id) | rename trace_id as trace_id_idx) inner | stats by (d) count() as n`,
		} {
			remoteQueries = nil
			rowsExpected := collectRows(single.RunQuery, qStr)
			rows := collectRows(runNetQuery, qStr)
			if !reflect.DeepEqual(rows, rowsExpected) {
				t.Fatalf("unexpected rows for %s, rerouteClass=%d\ngot\n%q\nwant\n%q", qStr, rerouteClass, rows, rowsExpected)
			}
			slices.Sort(remoteQueries)
			for i := 1; i < len(remoteQueries); i++ {
				if remoteQueries[i] == remoteQueries[i-1] {
					t.Fatalf("the query %s is executed multiple times for %s, rerouteClass=%d\n%s", remoteQueries[i], qStr, rerouteClass, strings.Join(remoteQueries, "\n"))
				}
			}
			colocatedQueries := 0
			for _, remoteQuery := range remoteQueries {
				if strings.Contains(remoteQuery, "!_placement_classes") {
					colocatedQueries++
				}
			}
			if colocatedQueries > 1 {
				t.Fatalf("unexpected colocated queries for %s, rerouteClass=%d; remote queries:\n%s", qStr, rerouteClass, strings.Join(remoteQueries, "\n"))
			}
			hasSplit := false
			for _, remoteQuery := range remoteQueries {
				if strings.Contains(remoteQuery, "_placement_classes") {
					hasSplit = true
				}
			}
			if hasSplit != (rerouteNode >= 0) {
				t.Fatalf("unexpected execution for %s, rerouteClass=%d; remote queries:\n%s", qStr, rerouteClass, strings.Join(remoteQueries, "\n"))
			}
		}
	}

	// no rerouting
	f(0, -1)

	// logs of the first node are partially rerouted to the second node
	f(0, 1)

	// logs of the second node are partially rerouted to the first node
	f(1, 0)
}
