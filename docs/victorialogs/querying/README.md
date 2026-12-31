---
build:
  list: never
  publishResources: false
  render: never
sitemap:
  disable: true
---
[VictoriaLogs](https://docs.victoriametrics.com/victorialogs/) can be queried with [LogsQL](https://docs.victoriametrics.com/victorialogs/logsql/)
via the following ways:

- [vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/)
- [Command-line interface](https://docs.victoriametrics.com/victorialogs/querying/#command-line)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)
- [Web UI](https://docs.victoriametrics.com/victorialogs/querying/#web-ui) - a web-based UI for querying logs
- [Grafana plugin](https://docs.victoriametrics.com/victorialogs/querying/#visualization-in-grafana)

## HTTP API

VictoriaLogs provides the following HTTP endpoints:

- [`/select/logsql/query`](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs) for querying logs.
- [`/select/logsql/tail`](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing) for live tailing of query results.
- [`/select/logsql/hits`](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats) for querying log hits stats over the given time range.
- [`/select/logsql/facets`](https://docs.victoriametrics.com/victorialogs/querying/#querying-facets) for querying the most frequent values per each field seen in the selected logs.
- [`/select/logsql/stats_query`](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats) for querying log stats at the given time.
- [`/select/logsql/stats_query_range`](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats) for querying log stats over the given time range.
- [`/select/logsql/stream_ids`](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream_ids) for querying `_stream_id` values of [log streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).
- [`/select/logsql/streams`](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams) for querying [log streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).
- [`/select/logsql/stream_field_names`](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names) for querying [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) field names.
- [`/select/logsql/stream_field_values`](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values) for querying [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) field values.
- [`/select/logsql/field_names`](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names) for querying [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) names.
- [`/select/logsql/field_values`](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values) for querying [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) values.
- [`/select/tenant_ids`](https://docs.victoriametrics.com/victorialogs/querying/#querying-tenants) for querying [tenants](https://docs.victoriametrics.com/victorialogs/#multitenancy) across the stored data.
- [`/select/tenant_aliases`](https://docs.victoriametrics.com/victorialogs/querying/#querying-tenant-aliases) for querying human-readable names of [tenants](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Resource usage limits](https://docs.victoriametrics.com/victorialogs/querying/#resource-usage-limits)

### Querying logs

Logs stored in VictoriaLogs can be queried at the `/select/logsql/query` HTTP endpoint.
The [LogsQL](https://docs.victoriametrics.com/victorialogs/logsql/) query must be passed via `query` argument.
For example, the following query returns all the log entries with the `error` word:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error'
```

This command returns all the logs with the `error` word, which are stored in the VictoriaLogs running at `localhost:9428`.
There are no limits on the number of returned logs - the command above may return billions of logs without any issues.
See [these docs](https://docs.victoriametrics.com/victorialogs/querying/#command-line) for details.

The response by default contains all the [fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) for the selected logs.
Use [`fields` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#fields-pipe) for selecting only the needed fields.

The log fields are returned in alphabetical order unless the query ends with [pipes](https://docs.victoriametrics.com/victorialogs/logsql/#pipes),
which explicitly set the order of the returned fields, such as:

- [`fields` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#fields-pipe).
  For example, `error | fields _time, level, _msg` returns `_time`, `level` and `_msg` fields in the specified order for logs with the `error` word in the `_msg` field.
- [`stats` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe).
  For example, `error | stats by (host) count() as requests` returns `host` and `requests` fields in the specified order.

The `query` argument can be passed either in the request url itself (aka HTTP GET request) or via request body
with the `x-www-form-urlencoded` encoding (aka HTTP POST request). The HTTP POST is useful for sending long queries
when they do not fit the maximum url length of the used clients and proxies.

See [LogsQL docs](https://docs.victoriametrics.com/victorialogs/logsql/) for details on what can be passed to the `query` arg.
The `query` arg must be properly encoded with [percent encoding](https://en.wikipedia.org/wiki/URL_encoding) when passing it to `curl`
or similar tools.

By default the `/select/logsql/query` returns all the log entries matching the given `query`. The response size can be limited in the following ways:

- By closing the response stream at any time. VictoriaLogs stops query execution and frees all the resources occupied by the request as soon as it detects closed client connection.
  So it is safe running [`*` query](https://docs.victoriametrics.com/victorialogs/logsql/#any-value-filter), which selects all the logs, even if trillions of logs are stored in VictoriaLogs.
- By specifying the maximum number of log entries, which can be returned in the response via `limit` query arg. For example, the following command returns
  up to 10 log entries with the biggest [`_time`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) values
  with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
  in the [`_msg` field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field):

  ```sh
  curl http://localhost:9428/select/logsql/query -d 'query=error' -d 'limit=10'
  ```

  Pass `sort_direction=asc` in order to return up to 10 log entries with the smallest `_time` values instead:

  ```sh
  curl http://localhost:9428/select/logsql/query -d 'query=error' -d 'limit=10' -d 'sort_direction=asc'
  ```

  The `sort_direction` query arg can be used only together with the `limit` query arg. It is ignored if the `query` doesn't return the `_time` field
  or changes the order of the returned logs, for example, via [`stats`](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe)
  or [`sort`](https://docs.victoriametrics.com/victorialogs/logsql/#sort-pipe) pipes.

- By adding [`limit` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#limit-pipe) to the query. For example, the following command returns up to 10 **random** log entries
  with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word) in the [`_msg` field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field):

  ```sh
  curl http://localhost:9428/select/logsql/query -d 'query=error | limit 10'
  ```

- By adding [`_time` filter](https://docs.victoriametrics.com/victorialogs/logsql/#time-filter). The time range for the query can be specified via optional
  `start` and `end` query args formatted according to [these docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
  The `end` arg is exclusive, so the `[start ... end)` time range is matched.
- By adding more specific [filters](https://docs.victoriametrics.com/victorialogs/logsql/#filters) to the query, which select lower number of logs.

If the `limit=N` query arg is passed to `/select/logsql/query`, then it may also accept the `offset=M` query arg. This allows building a simple pagination by selecting
up to `<N>` matching logs with the biggest [`_time`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) values on the selected time range,
while skipping `<M>` logs with the biggest `_time` values. If `sort_direction=asc` query arg is passed, then the logs with the smallest `_time` values are selected and skipped instead.

The `/select/logsql/query` endpoint returns [a stream of JSON lines](https://jsonlines.org/),
where each line contains JSON-encoded log entry in the form `{field1="value1",...,fieldN="valueN"}`.
Example response:

```
{"_msg":"error: disconnect from 19.54.37.22: Auth fail [preauth]","_stream":"{}","_time":"2023-01-01T13:32:13Z"}
{"_msg":"some other error","_stream":"{}","_time":"2023-01-01T13:32:15Z"}
```

Logs lines are sent to the response stream as soon as they are found in VictoriaLogs storage.
This means that the returned response may contain billions of lines for queries matching too many log entries.
The response can be interrupted at any time by closing the connection to VictoriaLogs server.
This allows post-processing the returned lines at the client side with the usual Unix commands such as `grep`, `jq`, `less`, `head`, etc.,
without worrying about resource usage at VictoriaLogs side. See [these docs](https://docs.victoriametrics.com/victorialogs/querying/#command-line) for more details.

The returned lines aren't sorted by default, since sorting disables the ability to send matching log entries to response stream as soon as they are found.
Query results can be sorted in the following ways:

- By passing `limit=N` query arg to `/select/logsql/query`. The up to `N` most recent matching log entries are returned by default.
  Pass `sort_direction=asc` to return up to `N` oldest matching log entries instead.
- By adding [`sort` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#sort-pipe) to the query.
- By using Unix `sort` command at client side according to [these docs](https://docs.victoriametrics.com/victorialogs/querying/#command-line).

The maximum query execution time is limited by `-search.maxQueryDuration` command-line flag value. This limit can be overridden to smaller values
on a per-query basis by passing the needed timeout via `timeout` query arg. For example, the following command limits query execution time
to 4.2 seconds:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error' -d 'timeout=4.2s'
```

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query searches
for log messages at `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/query -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=error'
```

The number of requests to `/select/logsql/query` can be [monitored](https://docs.victoriametrics.com/victorialogs/metrics/)
with [`vl_http_requests_total{path="/select/logsql/query"}`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_http_requests_total) metric.

The `/select/logsql/query` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/)
- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Live tailing](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing)
- [Querying hits stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats)
- [Querying log stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats)
- [Querying log range stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [Querying stream field names](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names)
- [Querying stream field values](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values)
- [Querying field names](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names)
- [Querying field values](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values)

#### Querying logs in CSV format

The [`/select/logsql/query`](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs) endpoint returns query results in CSV format
if `format=csv` query arg is passed to this endpoint.

Performance tip: it is recommended specifying the list of log fields to return via [`fields` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#fields-pipe)
or via [`stats` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe). If the query doesn't end with these pipes, then VictoriaLogs
automatically detects the list of fields to return in CSV format across all the selected logs. This may take additional time, since it requires additional scanning
for the selected logs. See [how VictoriaLogs stores each field as a separate column](https://victoriametrics.com/blog/victorialogs-internals-columnar-storage-on-disk/#42-each-field-is-a-column-so-queries-read-only-what-they-ask-for) for why selecting fewer fields reads less data.

### Live tailing

VictoriaLogs provides `/select/logsql/tail?query=<query>` HTTP endpoint, which returns live tailing results for the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/),
e.g. it works in the way similar to `tail -f` unix command. For example, the following command returns live tailing logs with the `error` word:

```sh
curl -N http://localhost:9428/select/logsql/tail -d 'query=error'
```

The `-N` command-line flag is essential to pass to `curl` during live tailing, since otherwise curl may delay displaying matching logs
because of internal response buffering. It is recommended using [vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/) for live tailing -
see [these docs](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/#live-tailing).

The `<query>` must conform the following rules:

- It cannot contain the following [pipes](https://docs.victoriametrics.com/victorialogs/logsql/#pipes):
  - pipes, which calculate stats over the logs - [`stats`](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe),
    [`uniq`](https://docs.victoriametrics.com/victorialogs/logsql/#uniq-pipe), [`top`](https://docs.victoriametrics.com/victorialogs/logsql/#top-pipe)
  - pipes, which change the order of logs - [`sort`](https://docs.victoriametrics.com/victorialogs/logsql/#sort-pipe)
  - pipes, which limit or ignore some logs - [`limit`](https://docs.victoriametrics.com/victorialogs/logsql/#limit-pipe),
    [`offset`](https://docs.victoriametrics.com/victorialogs/logsql/#offset-pipe).

- It must select [`_time`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) field.

- It is recommended to return [`_stream_id`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) field for more accurate live tailing
  across multiple streams.

- It isn't recommended to use the following [pipes](https://docs.victoriametrics.com/victorialogs/logsql/#pipes), since they may result in returning the same logs multiple times:
  - [`join`](https://docs.victoriametrics.com/victorialogs/logsql/#join-pipe) with a subquery, which returns different results over time
  - [`math`](https://docs.victoriametrics.com/victorialogs/logsql/#math-pipe) with `now()` or `rand()` functions

The log fields are returned in alphabetical order unless the query ends with [pipes](https://docs.victoriametrics.com/victorialogs/logsql/#pipes),
which explicitly set the order of the returned fields, such as [`fields`](https://docs.victoriametrics.com/victorialogs/logsql/#fields-pipe)
or [`stats`](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe).

Live tailing preserves the order of returned logs only within a single [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).
Logs from different streams may be returned out of order, since the order is tracked per stream.

Live tailing supports returning historical logs, which were ingested into VictoriaLogs before the start of live tailing. Pass `start_offset=<d>` query
arg to `/select/logsql/tail` where `<d>` is the duration for returning historical logs. For example, the following command returns historical logs
which were ingested into VictoriaLogs during the last hour, before starting live tailing:

```sh
curl -N http://localhost:9428/select/logsql/tail -d 'query=*' -d 'start_offset=1h'
```

Live tailing delays returning new logs for 5 seconds, so they could be properly delivered from log collectors to VictoriaLogs.
This delay is controlled by the `offset` query arg. If you see gaps in the logs delivered by live tailing, then increase the `offset` value in order to avoid the gaps.
For example, the following command delays delivering new logs for 30 seconds:

```sh
curl -N http://localhost:9428/select/logsql/tail -d 'query=*' -d 'offset=30s'
```

Live tailing checks for new logs every second. The frequency for the check can be changed via `refresh_interval` query arg.
For example, the following command instructs live tailing to check for new logs every 10 seconds:

```sh
curl -N http://localhost:9428/select/logsql/tail -d 'query=*' -d 'refresh_interval=10s'
```

It isn't recommended setting too low value for `refresh_interval` query arg, since this may increase load on VictoriaLogs without measurable benefits.

**Performance tip**: live tailing works the best if it matches newly ingested logs at relatively slow rate (e.g. up to 1K matching logs per second),
e.g. it is optimized for the case when real humans inspect the output of live tailing in the real time. If live tailing returns logs at too high rate,
then it is recommended adding more specific [filters](https://docs.victoriametrics.com/victorialogs/logsql/#filters) to the `<query>`, so it matches less logs.
Live tailing returns an error if the `<query>` matches more than 10000 logs at a single check for new logs (including a few seconds of already returned logs),
since such a query may result in excess memory usage.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query performs live tailing
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl -N http://localhost:9428/select/logsql/tail -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=error'
```

The number of currently executed live tailing requests to `/select/logsql/tail` can be [monitored](https://docs.victoriametrics.com/victorialogs/metrics/)
with [`vl_live_tailing_requests`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_live_tailing_requests) metric.

See also:

- [Live tailing in vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/#live-tailing)
- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying logs](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)

### Querying hits stats

VictoriaLogs provides `/select/logsql/hits?query=<query>&start=<start>&end=<end>&step=<step>&offset=<offset>` HTTP endpoint, which returns the number
of matching log entries for the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)`
time range grouped by `<step>` buckets with the given optional timezone `<offset>`. The returned results are sorted by time.

The returned timestamps are aligned to the `<step>` at the given timezone `<offset>`, so the first returned bucket can contain timestamp smaller than the `<start>`.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

The `<step>` and `<offset>` args can contain values in [the format specified here](https://docs.victoriametrics.com/victorialogs/logsql/#duration-values).

For example, the following command returns per-hour number of [log messages](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field)
with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word) over logs for the last 3 hours:

```sh
curl http://localhost:9428/select/logsql/hits -d 'query=error' -d 'start=3h' -d 'end=now' -d 'step=1h'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "hits": [
    {
      "fields": {},
      "timestamps": [
        "2024-01-01T00:00:00Z",
        "2024-01-01T01:00:00Z",
        "2024-01-01T02:00:00Z"
      ],
      "values": [
        410339,
        450311,
        899506
      ],
      "total": 1760176
    }
  ]
}
```

Additionally, any number of `field=<field_name>` args can be passed to `/select/logsql/hits` for grouping hits buckets by the mentioned `<field_name>` fields.
For example, the following query groups hits by `level` [field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) additionally to the provided `step`:

```sh
curl http://localhost:9428/select/logsql/hits -d 'query=*' -d 'start=3h' -d 'end=now' -d 'step=1h' -d 'field=level'
```

The grouped fields are put inside `"fields"` object:

```json
{
  "hits": [
    {
      "fields": {
        "level": "error"
      },
      "timestamps": [
        "2024-01-01T00:00:00Z",
        "2024-01-01T01:00:00Z",
        "2024-01-01T02:00:00Z"
      ],
      "values": [
        25,
        20,
        15
      ],
      "total": 60
    },
    {
      "fields": {
        "level": "info"
      },
      "timestamps": [
        "2024-01-01T00:00:00Z",
        "2024-01-01T01:00:00Z",
        "2024-01-01T02:00:00Z"
      ],
      "values": [
        25625,
        35043,
        25230
      ],
      "total": 85898
    }
  ]
}
```

Optional `fields_limit=N` query arg can be passed to `/select/logsql/hits` for limiting the number of unique `"fields"` groups to return to `N`.
If more than `N` unique `"fields"` groups is found, then top `N` `"fields"` groups with the maximum number of `"total"` hits are returned.
The remaining hits are returned in `"fields": {}` group.

Pass `ignore_pipes=1` query arg to `/select/logsql/hits` in order to ignore pipes from the `query` while obtaining hits to return.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns hits stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/hits -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=error'
```

The `/select/logsql/hits` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying facets](https://docs.victoriametrics.com/victorialogs/querying/#querying-facets)
- [Querying logs](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs)
- [Querying log stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats)
- [Querying log range stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying facets

VictoriaLogs provides `/select/logsql/facets?query=<query>&start=<start>&end=<end>` HTTP endpoint, which returns the most frequent values
per each [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) seen in the logs returned
by the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns the most frequent values per each field seen in the logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
over the last hour:

```sh
curl http://localhost:9428/select/logsql/facets -d 'query=_time:1h error'
```

Below is an example response:

```json
{
  "facets": [
    {
      "field_name": "kubernetes_container_name",
      "values": [
        {
          "field_value": "victoria-logs",
          "hits": 442378
        },
        {
          "field_value": "victoria-metrics",
          "hits": 34783
        }
      ]
    },
    {
      "field_name": "kubernetes_pod_name",
      "values": [
        {
          "field_value": "victoria-logs-0",
          "hits": 232385
        }
        {
          "field_value": "victoria-logs-1",
          "hits": 123898
        }
      ]
    }
  ]
}
```

The `hits` value shows the number of logs with the given `field_name=field_value` pair.

Pass `ignore_pipes=1` query arg to `/select/logsql/facets` in order to ignore pipes from the `query` while obtaining facets to return.

The number of values per each log field can be controlled via `limit` query arg. For example, the following command returns up to 3 most frequent values
per each log field seen in the logs over the last hour:

```sh
curl http://localhost:9428/select/logsql/facets -d 'query=_time:1h' -d 'limit=3'
```

The `/select/logsql/facets` endpoint ignores log fields, which contain too big number of unique values, since they can consume a lot of RAM to track.
The limit on the number of unique values per each log field can be controlled via `max_values_per_field` query arg. For example, the following command
returns the most frequent values across log fields containing up to 100000 unique values over the last hour:

```sh
curl http://localhost:9428/select/logsql/facets -d 'query=_time:1h' -d 'max_values_per_field=100000'
```

The `/select/logsql/facets` endpoint ignores log fields, which contain too long values.
The limit on the per-field value length can be controlled via `max_value_len` query arg. For example, the following command
returns the most frequent values across log fields containing values no longer than 100 bytes over the last hour:

```sh
curl http://localhost:9428/select/logsql/facets -d 'query=_time:1h' -d 'max_value_len=100'
```

By default the `/select/logsql/facets` endpoint doesn't return log fields, which contain the same constant value across all the logs matching the given `query`.
Add `keep_const_fields=1` query arg if you need such log fields:

```sh
curl http://localhost:9428/select/logsql/facets -d 'query=_time:1h' -d 'keep_const_fields=1'
```

The `/select/logsql/facets` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying hits stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying log stats

VictoriaLogs provides `/select/logsql/stats_query?query=<query>&time=<t>` HTTP endpoint, which returns log stats
for the given [`query`](https://docs.victoriametrics.com/victorialogs/logsql/) at the given timestamp `t`
in the format compatible with [Prometheus querying API](https://prometheus.io/docs/prometheus/latest/querying/api/#instant-queries).

The `<t>` arg can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<t>` is missing, then it equals to the current time.

The time range for the calculated stats can be additionally limited via optional `start` and `end` query args formatted according to
[these docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats). The `end` arg is exclusive,
so the `[start ... end)` time range is matched.
If `start` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `end` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

The `<query>` must contain [`stats` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe). The calculated stats is converted into metrics
with labels from `by(...)` clause of the `| stats by(...)` pipe.

The [`row_any`](https://docs.victoriametrics.com/victorialogs/logsql/#row_any-stats), [`row_min`](https://docs.victoriametrics.com/victorialogs/logsql/#row_min-stats)
and [`row_max`](https://docs.victoriametrics.com/victorialogs/logsql/#row_max-stats) stats functions create labels instead of metrics.

Additional labels can be created from metrics via [`format` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#format-pipe).
Additional metrics can be created from the existing metrics via [`math` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#math-pipe).

For example, the following command returns the number of logs per each `level` [field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
across logs over `2024-01-01` day by UTC:

```sh
curl http://localhost:9428/select/logsql/stats_query -d 'query=_time:1d | stats by (level) count(*)' -d 'time=2024-01-02Z'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {
        "metric": {
          "__name__": "count(*)",
          "level": "info"
        },
        "value": [
          1704153600,
          "20395342"
        ]
      },
      {
        "metric": {
          "__name__": "count(*)",
          "level": "warn"
        },
        "value": [
          1704153600,
          "1239222"
        ]
      },
      {
        "metric": {
          "__name__": "count(*)",
          "level": "error"
        },
        "value": [
          1704153600,
          "832"
        ]
      },
    ]
  }
}
```

The `/select/logsql/stats_query` API is useful for generating Prometheus-compatible alerts and calculating recording rules results.
It is used by [vmalert](https://docs.victoriametrics.com/victorialogs/vmalert/).

The `/select/logsql/stats_query` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying log range stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-range-stats)
- [Querying logs](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs)
- [Querying hits stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying log range stats

VictoriaLogs provides `/select/logsql/stats_query_range?query=<query>&start=<start>&end=<end>&step=<step>&offset=<offset>` HTTP endpoint, which returns log stats
for the given [`query`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range with the given `step` interval
and the given optional timezone offset specified in the `<offset>`.
The stats is returned in the format compatible with [Prometheus querying API](https://prometheus.io/docs/prometheus/latest/querying/api/#range-queries).

Every returned point at the timestamp `T` contains the stats for logs with the [`_time`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) field in the `[T, T+step)` interval.
The returned timestamps are aligned to the `<step>` at the given timezone `<offset>`, so the first returned point can have a timestamp smaller than the `<start>`.

Note that Prometheus and VictoriaMetrics return the stats for every interval at its end, not at its start.
Move every returned timestamp one `<step>` forward if you need to compare or combine these stats with the data from Prometheus or VictoriaMetrics.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

The `<step>` and `<offset>` args can contain values in [the format specified here](https://docs.victoriametrics.com/victorialogs/logsql/#duration-values).

Note: The `/select/logsql/stats_query_range` endpoint relies on `_time` field for time bucketing
and therefore does not allow any pipe to change or remove the `_time` before the `| stats ...` pipe.
In contrast, queries passed to [`/select/logsql/stats_query`](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats)
can include any pipes before the `| stats ...` pipe, including pipes that modify or remove the `_time` field.

The `<query>` must contain [`stats` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe). The calculated stats is converted into metrics
with labels from `by(...)` clause of the `| stats by(...)` pipe.

The [`row_any`](https://docs.victoriametrics.com/victorialogs/logsql/#row_any-stats), [`row_min`](https://docs.victoriametrics.com/victorialogs/logsql/#row_min-stats)
and [`row_max`](https://docs.victoriametrics.com/victorialogs/logsql/#row_max-stats) stats functions create labels instead of metrics.

Additional labels can be created from metrics via [`format` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#format-pipe).
Additional metrics can be created from the existing metrics via [`math` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#math-pipe).

It may be useful to use [`running_stats`](https://docs.victoriametrics.com/victorialogs/logsql/#running_stats-pipe)
and [`total_stats`](https://docs.victoriametrics.com/victorialogs/logsql/#total_stats-pipe) pipes for calculating running and total stats over the stats
returned by the [`stats` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe).

For example, the following command returns the number of logs per each `level` [field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
across logs over `2024-01-01` day by UTC with 6-hour granularity:

```sh
curl http://localhost:9428/select/logsql/stats_query_range -d 'query=* | stats by (level) count(*)' -d 'start=2024-01-01Z' -d 'end=2024-01-02Z' -d 'step=6h'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "status": "success",
  "data": {
    "resultType": "matrix",
    "result": [
      {
        "metric": {
          "__name__": "count(*)",
          "level": "info"
        },
        "values": [
          [
            1704067200,
            "103125"
          ],
          [
            1704088800,
            "102500"
          ],
          [
            1704110400,
            "103125"
          ],
          [
            1704132000,
            "102500"
          ]
        ]
      },
      {
        "metric": {
          "__name__": "count(*)",
          "level": "error"
        },
        "values": [
          [
            1704067200,
            "31"
          ],
          [
            1704088800,
            "25"
          ],
          [
            1704110400,
            "31"
          ],
          [
            1704132000,
            "125"
          ]
        ]
      }
    ]
  }
}
```

The `/select/logsql/stats_query_range` API is useful for generating Prometheus-compatible graphs in Grafana.
It is used by [Grafana plugin for VictoriaLogs](https://docs.victoriametrics.com/victorialogs/integrations/grafana/).

The `/select/logsql/stats_query_range` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying log stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-log-stats)
- [Querying logs](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs)
- [Querying hits stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying stream_ids

VictoriaLogs provides `/select/logsql/stream_ids?query=<query>&start=<start>&end=<end>` HTTP endpoint, which returns `_stream_id` values
for the [log streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) from results
of the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.
The response also contains the number of log results per every `_stream_id`.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns `_stream_id` values across logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
for the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/stream_ids -d 'query=error' -d 'start=5m' -d 'end=now'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "values": [
    {
      "value": "0000000000000000106955b1744a71b78bd3a88c755751e8",
      "hits": 442953
    },
    {
      "value": "0000000000000000b80988e6012df3520a8e20cd5353c52b",
      "hits": 59349
    },
    {
      "value": "0000000000000000f8d02151e40a6cbbb1edb2050ea910ba",
      "hits": 59277
    }
  ]
}
```

The `/select/logsql/stream_ids` endpoint supports optional `limit=N` query arg, which allows limiting the number of returned `_stream_id` values to `N`.
The endpoint returns arbitrary subset of `_stream_id` values if their number exceeds `N`, so `limit=N` cannot be used for pagination over big number of `_stream_id` values.
When the `limit` is reached, `hits` are zeroed, since they cannot be calculated reliably.

Pass `ignore_pipes=1` query arg to `/select/logsql/stream_ids` in order to ignore pipes from the `query` while obtaining log stream ids to return.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns `_stream_id` stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/stream_ids -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=_time:5m'
```

The `/select/logsql/stream_ids` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [Querying logs](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs)
- [Querying hits stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying streams

VictoriaLogs provides `/select/logsql/streams?query=<query>&start=<start>&end=<end>` HTTP endpoint, which returns [streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields)
from results of the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.
The response also contains the number of log results per every `_stream`.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns streams across logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
for the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/streams -d 'query=error' -d 'start=5m' -d 'end=now'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "values": [
    {
      "value": "{host=\"host-123\",app=\"foo\"}",
      "hits": 34980
    },
    {
      "value": "{host=\"host-124\",app=\"bar\"}",
      "hits": 32892
    },
    {
      "value": "{host=\"host-125\",app=\"baz\"}",
      "hits": 32877
    }
  ]
}
```

The `/select/logsql/streams` endpoint supports optional `limit=N` query arg, which allows limiting the number of returned streams to `N`.
The endpoint returns arbitrary subset of streams if their number exceeds `N`, so `limit=N` cannot be used for pagination over big number of streams.
When the `limit` is reached, `hits` are zeroed, since they cannot be calculated reliably.

Pass `ignore_pipes=1` query arg to `/select/logsql/streams` in order to ignore pipes from the `query` while obtaining log streams to return.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns stream stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/streams -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=_time:5m'
```

The `/select/logsql/streams` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying stream_ids](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream_ids)
- [Querying logs](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs)
- [Querying hits stats](https://docs.victoriametrics.com/victorialogs/querying/#querying-hits-stats)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying stream field names

VictoriaLogs provides `/select/logsql/stream_field_names?query=<query>&start=<start>&end=<end>` HTTP endpoint, which returns
[log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) field names from results
of the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.
The response also contains the number of log results per every field name.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns stream field names across logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
for the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/stream_field_names -d 'query=error' -d 'start=5m' -d 'end=now'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "values": [
    {
      "value": "app",
      "hits": 1033300623
    },
    {
      "value": "container",
      "hits": 1033300623
    },
    {
      "value": "datacenter",
      "hits": 1033300623
    }
  ]
}
```

Pass `filter=substring` query arg to `/select/logsql/stream_field_names` in order to return only the field names containing the given `substring`.

Pass `ignore_pipes=1` query arg to `/select/logsql/stream_field_names` in order to ignore pipes from the `query` while obtaining the field names to return.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns stream field names stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/stream_field_names -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=_time:5m'
```

The `/select/logsql/stream_field_names` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying stream field names](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names)
- [Querying field values](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying stream field values

VictoriaLogs provides `/select/logsql/stream_field_values?query=<query>&start=<start>&<end>&field=<fieldName>` HTTP endpoint,
which returns [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) field values for the field with the given `<fieldName>` name
from results of the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.
The response also contains the number of log results per every field value.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns values for the stream field `host` across logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
for the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/stream_field_values -d 'query=error' -d 'start=5m' -d 'end=now' -d 'field=host'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "values": [
    {
      "value": "host-1",
      "hits": 69426656
    },
    {
      "value": "host-2",
      "hits": 66507749
    }
  ]
}
```

The `/select/logsql/stream_field_values` endpoint supports optional `limit=N` query arg, which allows limiting the number of returned values to `N` with the biggest number of hits.
If the `limit` is exceeded, then a random set of values is returned with zeroed `hits`.

Pass `filter=substring` query arg to `/select/logsql/stream_field_values` in order to return only the field values containing the given `substring`.

Pass `ignore_pipes=1` query arg to `/select/logsql/stream_field_values` in order to ignore pipes from the `query` while obtaining the values to return for the given `field`.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns stream field values stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/stream_field_values -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=_time:5m'
```

The `/select/logsql/stream_field_values` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying stream field values](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values)
- [Querying field names](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying tenants

VictoriaLogs provides `/select/tenant_ids?start=<start>&end=<end>` endpoint, which returns [tenant ids](https://docs.victoriametrics.com/victorialogs/#multitenancy)
for the ingested logs on the given `[<start> ... <end>)` time range.

This endpoint must be called with empty `AccountID` request header for security reasons - this prevents from unauthorized calls for this endpoint
from clients who have access to the specified `AccountID` tenant. This can be enforced at `vmauth` side
according to [these docs](https://docs.victoriametrics.com/victoriametrics/vmauth/#modifying-http-headers).

Example response returned by the `/select/tenant_ids` endpoint:

```sh
[
  {
    "account_id": 0,
    "project_id": 0
  }
]
```

### Querying tenant aliases

VictoriaLogs provides `/select/tenant_aliases` endpoint, which returns human-readable names for [tenants](https://docs.victoriametrics.com/victorialogs/#multitenancy).
The names are set via the `-tenantAliases` command-line flag:

```sh
/path/to/victoria-logs -tenantAliases='0:0=k8s,0:1=nginx-access'
```

Example response returned by the `/select/tenant_aliases` endpoint:

```json
[
  {
    "account_id": 0,
    "project_id": 0,
    "alias": "k8s"
  },
  {
    "account_id": 0,
    "project_id": 1,
    "alias": "nginx-access"
  }
]
```

Unlike the [`/select/tenant_ids`](https://docs.victoriametrics.com/victorialogs/querying/#querying-tenants) endpoint, this endpoint can be called
with the `AccountID` and `ProjectID` request headers set. In this case it returns the alias for the requested tenant only, so clients restricted
to a single tenant at [vmauth](https://docs.victoriametrics.com/victoriametrics/vmauth/) side can see the name of their tenant without seeing
the names of other tenants. Tenants without an alias are returned as an empty list.

The aliases do not affect the way logs are ingested and queried - tenants are still identified by the `AccountID` and `ProjectID` request headers.

### Querying field names

VictoriaLogs provides `/select/logsql/field_names?query=<query>&start=<start>&end=<end>` HTTP endpoint, which returns field names
from results of the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.
The response also contains the number of log results per every field name.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns field names across logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
for the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/field_names -d 'query=error' -d 'start=5m' -d 'end=now'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "values": [
    {
      "value": "_msg",
      "hits": 1033300623
    },
    {
      "value": "_stream",
      "hits": 1033300623
    },
    {
      "value": "_time",
      "hits": 1033300623
    }
  ]
}
```

Pass `filter=substring` query arg to `/select/logsql/field_names` in order to return only the field names containing the given `substring`.

Pass `ignore_pipes=1` query arg to `/select/logsql/field_names` in order to ignore pipes from the `query` while obtaining the field names to return.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns field names stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/field_names -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=_time:5m'
```

The `/select/logsql/field_names` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying stream field names](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-names)
- [Querying field values](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-values)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

### Querying field values

VictoriaLogs provides `/select/logsql/field_values?query=<query>&field=<fieldName>&start=<start>&end=<end>` HTTP endpoint, which returns
unique values for the given `<fieldName>` [field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
from results of the given [`<query>`](https://docs.victoriametrics.com/victorialogs/logsql/) on the given `[<start> ... <end>)` time range.
The response also contains the number of log results per every field value.

The `<start>` and `<end>` args can contain values in [any supported format](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#timestamp-formats).
If `<start>` is missing, then it equals to the minimum timestamp across logs stored in VictoriaLogs.
If `<end>` is missing, then it equals to the maximum timestamp + 1ns across logs stored in VictoriaLogs.

For example, the following command returns unique values for `host` [field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
across logs with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word) for the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/field_values -d 'query=error' -d 'field=host' -d 'start=5m' -d 'end=now'
```

Below is an example JSON output returned from this endpoint:

```json
{
  "values": [
    {
      "value": "host-1",
      "hits": 69426656
    },
    {
      "value": "host-2",
      "hits": 66507749
    },
    {
      "value": "host-3",
      "hits": 65454351
    }
  ]
}
```

Pass `filter=substring` query arg to `/select/logsql/field_values` in order to return only the values containing the given `substring`.

The `/select/logsql/field_values` endpoint supports optional `limit=N` query arg, which allows limiting the number of returned values to `N`.
The endpoint returns arbitrary subset of values if their number exceeds `N`, so `limit=N` cannot be used for pagination over big number of field values.
When the `limit` is reached, `hits` are zeroed, since they cannot be calculated reliably.

Pass `ignore_pipes=1` query arg to `/select/logsql/field_values` in order to ignore pipes from the `query` while obtaining the values to return for the given `field`.

By default the `(AccountID=0, ProjectID=0)` [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy) is queried.
If you need querying other tenant, then specify it via `AccountID` and `ProjectID` http request headers. For example, the following query returns field values stats
for `(AccountID=12, ProjectID=34)` tenant:

```sh
curl http://localhost:9428/select/logsql/field_values -H 'AccountID: 12' -H 'ProjectID: 34' -d 'query=_time:5m'
```

The `/select/logsql/field_values` returns the following additional HTTP response headers:

- `VL-Request-Duration-Seconds` - the duration of the query until the first response byte.
- `VL-Partial-Response` - `false` if the response is complete, `true` if it is [partial](https://docs.victoriametrics.com/victorialogs/querying/#partial-responses) because of unavailable storage nodes, and `unknown` if this cannot be determined, e.g. for unbuffered streaming queries.
- `AccountID` and `ProjectID` - the requested [tenant](https://docs.victoriametrics.com/victorialogs/#multitenancy).

See also:

- [Extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters)
- [Querying stream field values](https://docs.victoriametrics.com/victorialogs/querying/#querying-stream-field-values)
- [Querying field names](https://docs.victoriametrics.com/victorialogs/querying/#querying-field-names)
- [Querying streams](https://docs.victoriametrics.com/victorialogs/querying/#querying-streams)
- [HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)

## Extra filters

All the [HTTP querying APIs](https://docs.victoriametrics.com/victorialogs/querying/#http-api) provided by VictoriaLogs support the following optional query args:

- `extra_filters` - this arg may contain extra [filters](https://docs.victoriametrics.com/victorialogs/logsql/#filters), which must be applied
  to the `query` before returning the results. Multiple `extra_filters` args may be passed in a single request.
  All the filters across all the `extra_filters` args are applied to the `query` then.
- `extra_stream_filters` - this arg may contain extra [stream filters](https://docs.victoriametrics.com/victorialogs/logsql/#stream-filter),
  which must be applied to the `query` before returning results. Multiple `extra_stream_filters` args may be passed in a single request.
  All the stream filters across all the `extra_stream_filters` args are applied to the `query` then.

Note that `extra_filters` and `extra_stream_filters` are global constraints. They are unconditionally propagated into all the subqueries
inside the `query` (for example, queries inside `| join ... (...)`, `| union(...)`, `...:in(<query>)`, etc). This behavior is needed for reliable access control (e.g. restricting queries to a subset of logs) - otherwise it can be bypassed via subqueries.

The `extra_filters` and `extra_stream_filters` values can also contain JSON object with `"field":"value"` entries. For example:

- the following JSON applies `namespace:=my-app and env:=prod` filter to the `query`
  passed to [HTTP querying APIs](https://docs.victoriametrics.com/victorialogs/querying/#http-api): `extra_filters={"namespace":"my-app","env":"prod"}` .

- the following JSON applies `{namespace="my-app",env="prod"}` [stream filter](https://docs.victoriametrics.com/victorialogs/logsql/#stream-filter)
  to the `query`: `extra_stream_filters={"namespace":"my-app","env":"prod"}` .

Every JSON entry may contain either a single string value or an array of values. An array of `{"field:["v1","v2",..."vN"]}` values is converted
into `field:in(v1, v2, ... vN)` [filter](https://docs.victoriametrics.com/victorialogs/logsql/#multi-exact-filter) when passed to `extra_filters`.
The same array is converted into `{field in (v1, v2, ..., vN)}` [stream filter](https://docs.victoriametrics.com/victorialogs/logsql/#stream-filter).

The arg passed to `extra_filters` and `extra_stream_filters` must be properly encoded with [percent encoding](https://en.wikipedia.org/wiki/Percent-encoding).

See also [hidden fields](https://docs.victoriametrics.com/victorialogs/querying/#hidden-fields).

## Hidden fields

All the [querying APIs at VictoriaLogs](https://docs.victoriametrics.com/victorialogs/querying/#http-api) accept optional `hidden_fields_filters` query arg,
which can be used for hiding the specific [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) during query execution.
These fields become invisible during query execution - they aren't visible during [filtering](https://docs.victoriametrics.com/victorialogs/logsql/#filters)
and they aren't visible during execution of all the [LogsQL pipes](https://docs.victoriametrics.com/victorialogs/logsql/#pipes).

This functionality is useful for restricting access to certain log fields with sensitive information for the particular authorized users.
The `hidden_fields_filters` query arg can be attached to the request by auth proxy such as [vmauth](https://docs.victoriametrics.com/victoriametrics/vmauth/)
according to [these docs](https://docs.victoriametrics.com/victoriametrics/vmauth/#enforcing-query-args).

VictoriaLogs accepts the following formats for the `hidden_fields_filters` query arg:

- Comma-separated list of field names or field name prefixes ending with `*`. For example, `hidden_fields_filters=pass*,pin` hides all the fields starting with `pass`
  plus the `pin` field.

- JSON array with field names or field name prefixes ending with `*`. For example, `hidden_fields_filters=["pass*","pin"]` is equivalent to the previous example.
  JSON array formatting allows specifying field names with commas contrary to the comma-separated formatting.

Multiple `hidden_fields_filters` args may be passed in a single request. The fields from all these args are hidden.
For example, `hidden_fields_filters=pass*&hidden_fields_filters=pin` is equivalent to the previous examples.

Make sure that the `hidden_fields_filters` value is properly encoded with [percent encoding](https://en.wikipedia.org/wiki/Percent-encoding).

The `_stream` field uniquely identifies a [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields), so the `hidden_fields_filters`
isn't applied to the contents of the `_stream` field in order to prevent from duplicate `_stream` values for distinct log streams.
For example, if the `_stream` field equals to `{app="nginx",env="prod"}`, then `hidden_fields_filters=app` doesn't hide `app="nginx"` from the `_stream` field.
It also doesn't prevent from searching for logs with `{app="nginx"}` [stream filter](https://docs.victoriametrics.com/victorialogs/logsql/#stream-filter).
So do not put sensitive log fields into `_stream` if you are going to hide them with `hidden_fields_filters`.

See also [extra filters](https://docs.victoriametrics.com/victorialogs/querying/#extra-filters).

## Partial responses

[VictoriaLogs cluster](https://docs.victoriametrics.com/victorialogs/cluster/) returns `502 Bad Gateway` response if some of the configured `vlstorage` nodes are unavailable.
This guarantees consistent query responses. There are practical cases where it is preferred to return partial responses (which may be inconsistent) if some of `vlstorage` nodes
are unavailable in the cluster. This can be done by the following ways:

- To pass `-search.allowPartialResponse` command-line flag to `vlselect`.
- To pass `allow_partial_response=1` query arg to [http querying APIs](https://docs.victoriametrics.com/victorialogs/querying/#http-api).
  This option overrides the `-search.allowPartialResponse` command-line flag.
- To pass `allow_partial_response` option to the query according to [these docs](https://docs.victoriametrics.com/victorialogs/logsql/#query-options).
  This option overrides the `allow_partial_response=1` query arg.

[HTTP querying APIs](https://docs.victoriametrics.com/victorialogs/querying/#http-api) return the `VL-Partial-Response` response header,
which is set to `true` if the response is partial, to `false` if the response is complete, and to `unknown` if this cannot be determined,
e.g. for unbuffered streaming queries. If partial responses are disabled, the header is always set to `false`.

See [high availability docs for VictoriaLogs cluster](https://docs.victoriametrics.com/victorialogs/cluster/#high-availability) for more details.

## Resource usage limits

VictoriaLogs provides the following options to limit resource usage by the executed queries:

- `-search.maxQueryTimeRange` command-line flag disallows queries without [time filters](https://docs.victoriametrics.com/victorialogs/logsql/#time-filter) and queries
  with too broad time filters, which select time ranges bigger than the value passed to `-search.maxQueryTimeRange`. For example, `-search.maxQueryTimeRange=1d` disallows queries,
  which select logs on time ranges bigger than one day.

- `-search.maxQueryDuration` command-line flag limits the maximum execution time for a single query. For example, `-search.maxQueryDuration=10s` limits the maximum
  query execution time to 10 seconds. The maximum query duration can be set to lower values via `timeout` query arg, which can be passed to all the [HTTP querying APIs](https://docs.victoriametrics.com/victorialogs/querying/#http-api).

- `-search.maxConcurrentRequests` command-line flag limits the number of concurrently executed queries. It isn't recommended setting it to too big values,
  since this usually results in the increased RAM usage and slowdown for the concurrently executed queries. VictoriaLogs waits for up to `-search.maxQueueDuration`
  before returning errors to queries, which cannot be executed because `-search.maxConcurrentRequests` limit is reached.

- The total memory, which concurrently executed queries may use for [pipes](https://docs.victoriametrics.com/victorialogs/logsql/#pipes) such as `stats`, `sort`, `uniq` or `join`,
  is limited to half of the memory available to VictoriaLogs (see `-memory.allowedPercent` and `-memory.allowedBytes` command-line flags).
  A query, which cannot obtain the needed memory, fails with an error. Retry it later.
  If the query fails even when no other heavy queries run, then narrow down its time range, add filters,
  or increase `-memory.allowedPercent` or `-memory.allowedBytes`.
  See [`vl_query_memory_usage_bytes`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_query_memory_usage_bytes) metric.

## Web UI

VictoriaLogs provides Web UI for logs [querying](https://docs.victoriametrics.com/victorialogs/logsql/) and exploration
at `http://localhost:9428/select/vmui/`. Try [VictoriaLogs web UI demo playground](https://play-vmlogs.victoriametrics.com/).

Web UI provides the following modes for displaying query results:

- `Group` - results are displayed as a table with rows grouped by [stream fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).
- `Table` - displays query results as a table. Click the arrow at the start of a row to see all the fields of that log entry.
- `JSON` - displays raw JSON response from [`/select/logsql/query` HTTP API](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs).
- `Live` - displays [live tailing](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing) results for the given query.

See also [command line interface](https://docs.victoriametrics.com/victorialogs/querying/#command-line).

### Building web UI from source

Web UI source code is located in the [`app/vmui` folder](https://github.com/VictoriaMetrics/VictoriaLogs/tree/master/app/vmui)
at [VictoriaLogs repository](https://github.com/VictoriaMetrics/VictoriaLogs/).
Follow [these instructions](https://github.com/VictoriaMetrics/VictoriaLogs/tree/master/app/vmui#updating-vmui-embedded-into-victorialogs)
in order to build Web UI into a js bundle and embed it into VictoriaLogs executable.

## Visualization in Grafana

[VictoriaLogs Grafana datasource](https://docs.victoriametrics.com/victorialogs/integrations/grafana/) allows you to query and visualize VictoriaLogs data in Grafana.
Try [playground for VictoriaLogs Grafana datasource](https://play-grafana.victoriametrics.com/d/lajgcmm/victorialogs-explorer-for-kubernetes-logs).

## Command-line

VictoriaLogs provides `vlogscli`, an interactive command-line tool for querying logs. See [how to use vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/).

VictoriaLogs [querying API](https://docs.victoriametrics.com/victorialogs/querying/#querying-logs) integrates well with `curl`
and other Unix command-line tools because of the following features:

- Matching log entries are sent to the response stream as soon as they are found.
  This allows forwarding the response stream to arbitrary [Unix pipes](https://en.wikipedia.org/wiki/Pipeline_(Unix))
  without waiting until the response finishes.
- Query execution speed is automatically adjusted to the speed of the client, which reads the response stream.
  For example, if the response stream is piped to `less` command, then the query is suspended
  until the `less` command reads the next block from the response stream.
- Query is automatically canceled when the client closes the response stream.
  For example, if the query response is piped to `head` command, then VictoriaLogs stops executing the query
  when the `head` command closes the response stream.

These features allow executing queries at command-line interface, which potentially select billions of rows,
without the risk of high resource usage (CPU, RAM, disk IO) at VictoriaLogs.

For example, the following query can return very big number of matching log entries (e.g. billions) if VictoriaLogs contains
many log messages with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word):

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error'
```

If the command above returns "never-ending" response, then just press `ctrl+C` at any time in order to cancel the query.
VictoriaLogs notices that the response stream is closed, so it cancels the query and stops consuming CPU, RAM and disk IO for this query.

Then use `head` command for investigating the returned log messages and narrowing down the query:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error' | head -10
```

The `head -10` command reads only the first 10 log messages from the response and then closes the response stream.
This automatically cancels the query at VictoriaLogs side, so it stops consuming CPU, RAM and disk IO resources.

Alternatively, you can limit the number of returned logs at VictoriaLogs side via [`limit` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#limit-pipe):

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error | limit 10'
```

Sometimes it may be more convenient to use `less` command instead of `head` during the investigation of the returned response:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error' | less
```

The `less` command reads the response stream on demand, when the user scrolls down the output.
VictoriaLogs suspends query execution when `less` stops reading the response stream.
It doesn't consume CPU and disk IO resources during this time. It resumes query execution
after the `less` continues reading the response stream.

Suppose that the initial investigation of the returned query results helped determining that the needed log messages contain
`cannot open file` [phrase](https://docs.victoriametrics.com/victorialogs/logsql/#phrase-filter).
Then the query can be narrowed down to `error AND "cannot open file"`
(see [these docs](https://docs.victoriametrics.com/victorialogs/logsql/#logical-filter) about `AND` operator).
Then run the updated command in order to continue the investigation:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error AND "cannot open file"' | head
```

Note that the `query` arg must be properly encoded with [percent encoding](https://en.wikipedia.org/wiki/URL_encoding) when passing it to `curl`
or similar tools. It is highly recommended to use [vlogscli](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/) -
it automatically performs all the needed encoding.

The `pipe the query to "head" or "less" -> investigate the results -> refine the query` iteration
can be repeated multiple times until the needed log messages are found.

The returned VictoriaLogs query response can be post-processed with any combination of Unix commands,
which are usually used for log analysis - `grep`, `jq`, `awk`, `sort`, `uniq`, `wc`, etc.

For example, the following command uses `wc -l` Unix command for counting the number of log messages
with the `error` [word](https://docs.victoriametrics.com/victorialogs/logsql/#word)
received from [streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields) with `app="nginx"` field
during the last 5 minutes:

```sh
curl http://localhost:9428/select/logsql/query -d 'query={app="nginx"} AND _time:5m AND error' | wc -l
```

See [these docs](https://docs.victoriametrics.com/victorialogs/logsql/#stream-filter) about `_stream` filter,
[these docs](https://docs.victoriametrics.com/victorialogs/logsql/#time-filter) about `_time` filter
and [these docs](https://docs.victoriametrics.com/victorialogs/logsql/#logical-filter) about `AND` operator.

Alternatively, you can count the number of matching logs at VictoriaLogs side with [`stats` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#stats-pipe):

```sh
curl http://localhost:9428/select/logsql/query -d 'query={app="nginx"} AND _time:5m AND error | stats count() logs_with_error'
```

The following example shows how to sort query results by the [`_time` field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) with traditional Unix tools:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error' | jq -r '._time + " " + ._msg' | sort | less
```

This command uses `jq` for extracting [`_time`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field)
and [`_msg`](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field) fields from the returned results,
and piping them to `sort` command.

Note that the `sort` command needs to read all the response stream before returning the sorted results. So the command above
can take non-trivial amounts of time if the `query` returns too many results. The solution is to narrow down the `query`
before sorting the results. See [these tips](https://docs.victoriametrics.com/victorialogs/logsql/#performance-tips)
on how to narrow down query results.

Alternatively, sorting of matching logs can be performed at VictoriaLogs side via [`sort` pipe](https://docs.victoriametrics.com/victorialogs/logsql/#sort-pipe):

```sh
curl http://localhost:9428/select/logsql/query -d 'query=error | sort by (_time)' | less
```

The following example calculates stats on the number of log messages received during the last 5 minutes
grouped by `log.level` [field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) with traditional Unix tools:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=_time:5m log.level:*' | jq -r '."log.level"' | sort | uniq -c
```

The query selects all the log messages with non-empty `log.level` field via ["any value" filter](https://docs.victoriametrics.com/victorialogs/logsql/#any-value-filter),
then pipes them to `jq` command, which extracts the `log.level` field value from the returned JSON stream, then the extracted `log.level` values
are sorted with `sort` command and, finally, they are passed to `uniq -c` command for calculating the needed stats.

Alternatively, all the stats calculations above can be performed at VictoriaLogs side via [`stats by(...)`](https://docs.victoriametrics.com/victorialogs/logsql/#stats-by-fields):

```sh
curl http://localhost:9428/select/logsql/query -d 'query=_time:5m log.level:* | stats by (log.level) count() matching_logs'
```

See also:

- [Key concepts](https://docs.victoriametrics.com/victorialogs/keyconcepts/).
- [LogsQL docs](https://docs.victoriametrics.com/victorialogs/logsql/).
