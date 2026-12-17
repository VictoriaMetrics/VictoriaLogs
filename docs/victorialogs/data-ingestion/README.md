---
build:
  list: never
  publishResources: false
  render: never
sitemap:
  disable: true
---

[VictoriaLogs](https://docs.victoriametrics.com/victorialogs/) and [vlagent](https://docs.victoriametrics.com/victorialogs/vlagent/)
can accept logs from the following log collectors:

- Syslog, Rsyslog and Syslog-ng - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/syslog/).
- Filebeat - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/filebeat/).
- Fluentbit - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/fluentbit/).
- Fluentd - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/fluentd/).
- Logstash - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/logstash/).
- Vector - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/vector/).
- Promtail (aka Grafana Loki, Grafana Agent or Grafana Alloy) - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/promtail/).
- Telegraf - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/telegraf/).
- OpenTelemetry Collector - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/).
- Journald - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/journald/).
- DataDog - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/datadog-agent/).
- Splunk - see [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/splunk/).

The ingested logs can be queried according to [these docs](https://docs.victoriametrics.com/victorialogs/querying/).

See also:

- [Data ingestion troubleshooting](https://docs.victoriametrics.com/victorialogs/data-ingestion/#troubleshooting).

## HTTP APIs

VictoriaLogs supports the following data ingestion HTTP APIs:

- Elasticsearch bulk API. See [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#elasticsearch-bulk-api).
- JSON stream API aka [ndjson](https://jsonlines.org/). See [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#json-stream-api).
- Loki JSON API. See [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#loki-json-api).
- OpenTelemetry API. See [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#opentelemetry-api).
- Journald export format. See [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/journald/).
- Splunk. See [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/splunk/).

VictoriaLogs accepts optional [HTTP parameters](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters) at data ingestion HTTP APIs.

### Elasticsearch bulk API

VictoriaLogs accepts logs in [Elasticsearch bulk API](https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-bulk.html)
/ [OpenSearch Bulk API](http://opensearch.org/docs/1.2/opensearch/rest-api/document-apis/bulk/) format
at `http://localhost:9428/insert/elasticsearch/_bulk` endpoint.

The following command pushes a single log line to VictoriaLogs:

```sh
echo '{"create":{}}
{"_msg":"cannot open file","_time":"0","host.name":"host123"}
' | curl -X POST -H 'Content-Type: application/json' --data-binary @- http://localhost:9428/insert/elasticsearch/_bulk
```

It is possible to push arbitrary number of log lines in a single request to this API - it parses logs line-by-line
and immediately stores them into VictoriaLogs. It stops parsing logs on the first encountered error and returns
the error to the client, so it could be quickly identified and resolved.

If the [timestamp field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) is set to `"0"`,
then the current timestamp at VictoriaLogs side is used per each ingested log line.
Otherwise the timestamp field must be in one of the following formats:

- [ISO8601](https://en.wikipedia.org/wiki/ISO_8601) or [RFC3339](https://www.rfc-editor.org/rfc/rfc3339).
  For example, `2023-06-20T15:32:10Z` or `2023-06-20 15:32:10.123456789+02:00`.
  If timezone information is missing (for example, `2023-06-20 15:32:10`),
  then the time is parsed in the local timezone of the host where VictoriaLogs runs.
  See [how to control local timezone at VictoriaLogs server](https://docs.victoriametrics.com/victorialogs/#server-side-timezone).

- Unix timestamp in seconds, milliseconds, microseconds or nanoseconds. For example, `1686026893` (seconds), `1686026893735` (milliseconds),
  `1686026893735321` (microseconds) or `1686026893735321098` (nanoseconds).

See [these docs](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) for details on fields,
which must be present in the ingested log messages.

The API accepts various http parameters, which can change the data ingestion behavior - [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters) for details.

The following command verifies that the data has been successfully ingested to VictoriaLogs by [querying](https://docs.victoriametrics.com/victorialogs/querying/) it:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=host.name:host123'
```

The command should return the following response:

```sh
{"_msg":"cannot open file","_stream":"{}","_time":"2023-06-21T04:24:24Z","host.name":"host123"}
```

The response by default contains all the [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
See [how to query specific fields](https://docs.victoriametrics.com/victorialogs/logsql/#querying-specific-fields).

The duration of requests to `/insert/elasticsearch/_bulk` can be monitored with [`vl_http_request_duration_seconds{path="/insert/elasticsearch/_bulk"}`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_http_request_duration_seconds) metric.

See also:

- [How to debug data ingestion](https://docs.victoriametrics.com/victorialogs/data-ingestion/#troubleshooting).
- [HTTP parameters, which can be passed to the API](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters).
- [How to query VictoriaLogs](https://docs.victoriametrics.com/victorialogs/querying/).

### JSON stream API

VictoriaLogs accepts JSON line stream aka [ndjson](https://jsonlines.org/) at `http://localhost:9428/insert/jsonline` endpoint.

The following command pushes multiple log lines to VictoriaLogs:

 ```sh
echo '{ "log": { "level": "info", "message": "hello world" }, "date": "0", "stream": "stream1" }
{ "log": { "level": "error", "message": "oh no!" }, "date": "0", "stream": "stream1" }
{ "log": { "level": "info", "message": "hello world" }, "date": "0", "stream": "stream2" }
' | curl -X POST -H 'Content-Type: application/stream+json' --data-binary @- \
  'http://localhost:9428/insert/jsonline?_stream_fields=stream&_time_field=date&_msg_field=log.message'
```

It is possible to push unlimited number of log lines in a single request to this API.

VictoriaLogs skips invalid JSON lines and continues parsing the remaining lines. It logs the warning
with the reason why it skipped invalid JSON lines. It also increments the [`vl_http_errors_total{path="/insert/jsonline"}`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_http_errors_total) counter
at the [`/metrics` page](https://docs.victoriametrics.com/victorialogs/#monitoring) per every invalid JSON line.

If the [timestamp field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field) is set to `"0"`,
then the current timestamp at VictoriaLogs side is used per each ingested log line.
Otherwise the timestamp field must be in one of the following formats:

- [ISO8601](https://en.wikipedia.org/wiki/ISO_8601) or [RFC3339](https://www.rfc-editor.org/rfc/rfc3339).
  For example, `2023-06-20T15:32:10Z` or `2023-06-20 15:32:10.123456789+02:00`.
  If timezone information is missing (for example, `2023-06-20 15:32:10`),
  then the time is parsed in the local timezone of the host where VictoriaLogs runs.
  See [how to control local timezone at VictoriaLogs server](https://docs.victoriametrics.com/victorialogs/#server-side-timezone).

- Unix timestamp in seconds, milliseconds, microseconds or nanoseconds. For example, `1686026893` (seconds), `1686026893735` (milliseconds),
  `1686026893735321` (microseconds) or `1686026893735321098` (nanoseconds).

See [these docs](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) for details on fields,
which must be present in the ingested log messages.

The API accepts various http parameters, which can change the data ingestion behavior - [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters) for details.

The following command verifies that the data has been successfully ingested into VictoriaLogs by [querying](https://docs.victoriametrics.com/victorialogs/querying/) it:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=log.level:*'
```

The command should return the following response:

```sh
{"_msg":"hello world","_stream":"{stream=\"stream2\"}","_time":"2023-06-20T13:35:11.56789Z","log.level":"info"}
{"_msg":"hello world","_stream":"{stream=\"stream1\"}","_time":"2023-06-20T15:31:23Z","log.level":"info"}
{"_msg":"oh no!","_stream":"{stream=\"stream1\"}","_time":"2023-06-20T15:32:10.567Z","log.level":"error"}
```

The response by default contains all the [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
See [how to query specific fields](https://docs.victoriametrics.com/victorialogs/logsql/#querying-specific-fields).

The duration of requests to `/insert/jsonline` can be monitored with [`vl_http_request_duration_seconds{path="/insert/jsonline"}`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_http_request_duration_seconds) metric.

See also:

- [How to debug data ingestion](https://docs.victoriametrics.com/victorialogs/data-ingestion/#troubleshooting).
- [HTTP parameters, which can be passed to the API](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters).
- [How to query VictoriaLogs](https://docs.victoriametrics.com/victorialogs/querying/).

### Loki JSON API

VictoriaLogs accepts logs in [Loki JSON API](https://grafana.com/docs/loki/latest/reference/loki-http-api/#ingest-logs) format at `http://localhost:9428/insert/loki/api/v1/push` endpoint.

The following command pushes a single log line to Loki JSON API at VictoriaLogs:

```sh
curl -H "Content-Type: application/json" -XPOST "http://localhost:9428/insert/loki/api/v1/push" --data-raw \
  '{"streams": [{ "stream": { "instance": "host123", "job": "app42" }, "values": [ [ "0", "foo fizzbuzz bar" ] ] }]}'
```

It is possible to push thousands of log streams and log lines in a single request to this API.

The following command verifies that the data has been successfully ingested into VictoriaLogs by [querying](https://docs.victoriametrics.com/victorialogs/querying/) it:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=fizzbuzz'
```

The command should return the following response:

```sh
{"_msg":"foo fizzbuzz bar","_stream":"{instance=\"host123\",job=\"app42\"}","_time":"2023-07-20T23:01:19.288676497Z"}
```

The response by default contains all the [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
See [how to query specific fields](https://docs.victoriametrics.com/victorialogs/logsql/#querying-specific-fields).

The `/insert/loki/api/v1/push` accepts various http parameters, which can change the data ingestion behavior - [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters) for details.
There is no need in specifying `_msg_field` and `_time_field` query args, since VictoriaLogs automatically extracts log message and timestamp from the ingested Loki data.

The `_stream_fields` arg is optional. If it isn't set, then all the labels inside the `"stream":{...}` are treated
as [log stream fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields). Use `_stream_fields` query arg for overriding the list of stream fields.
For example, the following query instructs using only the `instance` label from the `"stream":{...}` as a stream field, while `ip` and `trace_id` fields will be stored
as usual [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model):

```sh
curl -H "Content-Type: application/json" -XPOST "http://localhost:9428/insert/loki/api/v1/push?_stream_fields=instance" --data-raw \
  '{"streams": [{ "stream": { "instance": "host123", "ip": "foo", "trace_id": "bar" }, "values": [ [ "0", "foo fizzbuzz bar" ] ] }]}'
```

The duration of requests to `/insert/loki/api/v1/push` can be monitored with [`vl_http_request_duration_seconds{path="/insert/loki/api/v1/push"}`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_http_request_duration_seconds) metric.

See also:

- [How to debug data ingestion](https://docs.victoriametrics.com/victorialogs/data-ingestion/#troubleshooting).
- [HTTP parameters, which can be passed to the API](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters).
- [How to query VictoriaLogs](https://docs.victoriametrics.com/victorialogs/querying/).

### Opentelemetry API

VictoriaLogs accepts logs in [OpenTelemetry format](https://opentelemetry.io/docs/specs/otel/logs/data-model/) at the `/insert/opentelemetry/v1/logs` HTTP endpoint.
See more details [in these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/).

### HTTP parameters

VictoriaLogs accepts the following configuration parameters via [HTTP headers](https://en.wikipedia.org/wiki/List_of_HTTP_header_fields)
or via [HTTP query string args](https://en.wikipedia.org/wiki/Query_string) at [data ingestion HTTP APIs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-apis).
HTTP query string parameters have priority over HTTP Headers.

#### HTTP Query string parameters

All the [HTTP-based data ingestion protocols](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-apis) support the following [HTTP query string](https://en.wikipedia.org/wiki/Query_string) args:

- `_msg_field` - the name of the [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  containing [log message](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field).
  This is usually the `message` field for Filebeat and Logstash.

  The `_msg_field` arg may contain comma-separated list of field names. In this case the first non-empty field from the list
  is treated as [log message](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field).

  If the `_msg_field` arg isn't set, then VictoriaLogs reads the log message from the `_msg` field. If the `_msg` field is empty,
  then it is set to `-defaultMsgValue` command-line flag value.

- `_time_field` - the name of the [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  containing [log timestamp](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field).
  This is usually the `@timestamp` field for Filebeat and Logstash.

  The `_time_field` arg may contain comma-separated list of field names. In this case the first non-empty field from the list
  is used as log timestamp.

  If the `_time_field` arg isn't set, then VictoriaLogs reads the timestamp from the `_time` field. If this field doesn't exist, then the current timestamp is used.

- `_stream_fields` - comma-separated list of [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) names,
  which uniquely identify every [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).

  If the `_stream_fields` arg isn't set, then the stream fields are extracted from the `_stream` field.
  For example, if the `_stream={host="abc",app="nginx"}`, then `host="abc"` and `app="nginx"` are used as stream fields.
  The input log entry must contain these fields with the same values. Otherwise the input log entry is skipped, and the error message is written into VictoriaLogs' log.

  If the `_stream_fields` arg isn't set and the input log entry doesn't contain the `_stream` field, then this entry is stored to the default log stream - `{}`.

- `ignore_fields` - an optional comma-separated list of [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) names,
  which must be ignored during data ingestion. The list may contain field name prefixes ending with `*` such a `some-prefix*`.
  In this case all the log fields starting with `some-prefix` are ignored.

- `decolorize_fields` - an optional comma-separated list of [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  where ANSI color codes must be removed during data ingestion. The list may contain field name prefixes ending with `*` such as `some-prefix*`.
  In this case all ANSI color codes are removed from all the fields starting with `some-prefix`.

- `extra_fields` - an optional comma-separated list of [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model),
  which must be added to all the ingested logs. The format of every `extra_fields` entry is `field_name=field_value`.
  If the log entry contains fields from the `extra_fields`, then they are overwritten by the values specified in `extra_fields`.

- `preserve_json_keys` - an optional comma-separated list of JSON keys for values,
  which mustn't be flattened according to [these rules](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
  For example, `preserve_json_keys=host.os` preserves `host.os` field value as `{"version":"1.2.3"}` string
  for the input JSON `{"host":{"os":{"version":"1.2.3"}}}`. If the `preserve_json_keys` isn't set to `host.os`,
  then the given JSON is parsed into `host.os.version` field with the `1.2.3` value.

- `debug` - if this arg is set to `1`, then the ingested logs aren't stored in VictoriaLogs. Instead,
  the ingested data is logged by VictoriaLogs, so it can be investigated later.

See also [HTTP headers](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-headers).

#### HTTP headers

All the [HTTP-based data ingestion protocols](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-apis) support the following [HTTP Headers](https://en.wikipedia.org/wiki/List_of_HTTP_header_fields)
additionally to [HTTP query args](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-query-string-parameters):

- `AccountID` - accountID of the tenant to ingest data to. See [multitenancy docs](https://docs.victoriametrics.com/victorialogs/#multitenancy) for details.

- `ProjectID`- projectID of the tenant to ingest data to. See [multitenancy docs](https://docs.victoriametrics.com/victorialogs/#multitenancy) for details.

- `VL-Msg-Field` - the name of the [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  containing [log message](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field).
  This is usually the `message` field for Filebeat and Logstash.

  The `VL-Msg-Field` header may contain comma-separated list of field names. In this case the first non-empty field from the list
  is treated as [log message](https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field).

  If the `VL-Msg-Field` header isn't set, then VictoriaLogs reads log message from the `_msg` field. If the `_msg` field is empty,
  then it is set to `-defaultMsgValue` command-line flag value.

- `VL-Time-Field` - the name of the [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  containing [log timestamp](https://docs.victoriametrics.com/victorialogs/keyconcepts/#time-field).
  This is usually the `@timestamp` field for Filebeat and Logstash.

  The `VL-Time-Field` header may contain comma-separated list of field names. In this case the first non-empty field from the list
  is treated as log timestamp.

  If the `VL-Time-Field` header isn't set, then VictoriaLogs reads the timestamp from the `_time` field. If this field doesn't exist, then the current timestamp is used.

- `VL-Stream-Fields` - comma-separated list of [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) names,
  which uniquely identify every [log stream](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).

  If the `VL-Stream-Fields` header isn't set, then all the ingested logs are written to default log stream - `{}`.

- `VL-Ignore-Fields` - an optional comma-separated list of [log field](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model) names,
  which must be ignored during data ingestion. The list may contain field name prefixes ending with `*` such a `some-prefix*`.
  In this case all the log fields starting with `some-prefix` are ignored.

- `VL-Decolorize-Fields` - an optional comma-separated list of [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  where ANSI color codes must be removed during data ingestion. The list may contain field name prefixes ending with `*` such as `some-prefix*`.
  In this case ANSI color codes are removed from all the log fields starting with `some-prefix`.

- `VL-Extra-Fields` - an optional comma-separated list of [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model),
  which must be added to all the ingested logs. The format of every `extra_fields` entry is `field_name=field_value`.
  If the log entry contains fields from the `extra_fields`, then they are overwritten by the values specified in `extra_fields`.

- `VL-Preserve-JSON-Keys` - an optional comma-separated list of JSON keys for values,
  which mustn't be flattened according to [these rules](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
  For example, `VL-Preserve-JSON-Keys: host.os` preserves `host.os` field value as `{"version":"1.2.3"}` string
  for the input JSON `{"host":{"os":{"version":"1.2.3"}}}`. If the `VL-Preserve-JSON-Keys` header isn't set to `host.os`,
  then the given JSON is parsed into `host.os.version` field with the `1.2.3` value.

- `VL-Debug` - if this parameter is set to `1`, then the ingested logs aren't stored in VictoriaLogs. Instead,
  the ingested data is logged by VictoriaLogs, so it can be investigated later.

See also [HTTP Query string parameters](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-query-string-parameters).

## Decolorizing

If the ingested logs contain [ANSI color codes](https://en.wikipedia.org/wiki/ANSI_escape_code), then it is recommended dropping these color codes before
storing the logs in VictoriaLogs. This simplifies further querying and analysis of such logs.

Decolorizing can be done either at the log collector / shipper side or at the VictoriaLogs side with `decolorize_fields` HTTP query arg
and `VL-Decolorize-Fields` HTTP request header according to [these docs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters).

## Rate limiting

By default VictoriaLogs and [vlagent](https://docs.victoriametrics.com/victorialogs/vlagent/) accept logs at any rate.
The following command-line flags limit the data ingestion rate:

- `-insert.maxLogsPerSecond` - the maximum number of [log entries](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model), which can be ingested per second.
- `-insert.maxBytesPerSecond` - the maximum size of log entries, which can be ingested per second. It supports `KB`, `MB`, `GB`, `KiB`, `MiB` and `GiB` suffixes.
  For example, `-insert.maxBytesPerSecond=10MB`. The size is calculated over the parsed log entries in the same way
  as the [`vl_bytes_ingested_total`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_bytes_ingested_total) metric,
  so it doesn't depend on the data ingestion protocol and on the compression of the ingested data.

For example, the following command limits the data ingestion rate by 10K log entries per second and by 5MB per second:

```sh
./victoria-logs -insert.maxLogsPerSecond=10000 -insert.maxBytesPerSecond=5MB
```

The limits are global - they are applied to the summary data ingestion rate across all the data ingestion protocols and all the tenants.
The limits can be used together - the data ingestion is limited when any of them is exceeded.
The limits are checked sequentially, so the delays are summed when both limits are exceeded at the same time.

When the limit is exceeded, the data ingestion is throttled: VictoriaLogs accepts logs at the configured rate, so clients sending more logs see delayed responses and backpressure.
The throttling is performed by suspending the data ingestion until the next second.
The rate limiter itself neither rejects nor drops logs; it is up to the client to deal with the reduced data ingestion rate,
for example by buffering logs, by sending less logs or by dropping them on timeout:

- HTTP requests with logs are throttled in the middle of the request processing.
  The response is returned to the client after all the logs from the request are ingested at the allowed rate.
  For example, a request with 10 seconds worth of the limit takes at least 9 seconds.
- [Syslog](https://docs.victoriametrics.com/victorialogs/data-ingestion/syslog/) connections over TCP are throttled by suspending reading the data from the client.
- [Syslog](https://docs.victoriametrics.com/victorialogs/data-ingestion/syslog/) messages received over UDP are read at the reduced rate, so the excess messages are dropped by the operating system.

A throttled HTTP request isn't canceled when the client closes the connection, since the request may be already read into memory.
Its logs are ingested after the delay. If the client re-sends the request after the timeout, then the logs are ingested twice.
Make sure that the request timeout at the client side is big enough, or reduce the size of the requests, in order to avoid duplicate logs.

The limit is shared among all the clients. If some clients constantly send more logs than allowed by the limit,
then the data ingestion from other clients is delayed too.

The limits are applied per process. Set them at `vlinsert` nodes in [cluster setup](https://docs.victoriametrics.com/victorialogs/cluster/).
Setting them at `vlstorage` nodes throttles the data received from `vlinsert` nodes, which may treat slow `vlstorage` nodes as unavailable.

The limits aren't applied to logs collected by vlagent itself from [files](https://docs.victoriametrics.com/victorialogs/vlagent/) and from Kubernetes Pods.
Use `-remoteWrite.rateLimit` command-line flag for limiting the rate of the data sent by vlagent to `-remoteWrite.url`.

The following [metrics](https://docs.victoriametrics.com/victorialogs/metrics/) help monitoring the rate limiting:

- [`vl_insert_rate_limit`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_insert_rate_limit) - the configured limits.
- [`vl_insert_rate_limit_reached_total`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_insert_rate_limit_reached_total) - the number of times the data ingestion was throttled because of the exceeded limit.

A throttled HTTP request occupies one of `-maxConcurrentInserts` slots for concurrently processed data ingestion requests while it waits.
If clients constantly send more logs than allowed by the limit, then all the slots may become occupied by throttled requests.
New requests wait for a free slot for up to `-insert.maxQueueDuration` in this case, and then they are rejected with `503 Service Unavailable` error.
Throttled [syslog](https://docs.victoriametrics.com/victorialogs/data-ingestion/syslog/) connections occupy these slots too.
Syslog data, which cannot obtain a free slot during `-insert.maxQueueDuration`, is dropped: the TCP connection is closed and the UDP packet is discarded.

## Troubleshooting

The following command can be used for verifying whether the data is successfully ingested into VictoriaLogs:

```sh
curl http://localhost:9428/select/logsql/query -d 'query=*' | head
```

This command selects all the data ingested into VictoriaLogs via [HTTP query API](https://docs.victoriametrics.com/victorialogs/querying/#http-api)
using [any value filter](https://docs.victoriametrics.com/victorialogs/logsql/#any-value-filter),
while `head` cancels query execution after reading the first 10 log lines. See [these docs](https://docs.victoriametrics.com/victorialogs/querying/#command-line)
for more details on how `head` integrates with VictoriaLogs.

The response by default contains all the [log fields](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
See [how to query specific fields](https://docs.victoriametrics.com/victorialogs/logsql/#querying-specific-fields).

VictoriaLogs provides the following command-line flags, which can help debugging data ingestion issues:

- `-logNewStreams` - if this flag is passed to VictoriaLogs, then it logs all the newly
  registered [log streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields).
  This may help debugging [high cardinality issues](https://docs.victoriametrics.com/victorialogs/keyconcepts/#high-cardinality).
  Logging of new streams can be also enabled for the given number of seconds - see [these docs](https://docs.victoriametrics.com/victorialogs/#logging-new-streams).
- `-logIngestedRows` - if this flag is passed to VictoriaLogs, then it logs all the ingested
  [log entries](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model).
  See also `debug` [parameter](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-parameters).

VictoriaLogs exposes various [metrics](https://docs.victoriametrics.com/victorialogs/metrics/), which may help debugging data ingestion issues:

- [`vl_rows_ingested_total`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_rows_ingested_total) - the number of ingested [log entries](https://docs.victoriametrics.com/victorialogs/keyconcepts/#data-model)
  since the last VictoriaLogs restart. If this number increases over time, then logs are successfully ingested into VictoriaLogs.
  The ingested logs can be inspected in the following ways:
  - By passing `debug=1` parameter to every request to [data ingestion APIs](https://docs.victoriametrics.com/victorialogs/data-ingestion/#http-apis). The ingested rows aren't stored in VictoriaLogs
    in this case. Instead, they are logged, so they can be investigated later.
    The [`vl_rows_dropped_total`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_rows_dropped_total) metric is incremented for each logged row.
  - By passing `-logIngestedRows` command-line flag to VictoriaLogs. In this case it logs all the ingested data, so it can be investigated later.
- [`vl_streams_created_total`](https://docs.victoriametrics.com/victorialogs/metrics/#vl_streams_created_total) - the number of [log streams](https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields)
  registered in daily partitions since the last VictoriaLogs restart. The same stream is counted again when it is registered
  in another daily partition. If this metric increases much faster than expected outside the normal creation of daily partitions, it may indicate
  [high cardinality issues](https://docs.victoriametrics.com/victorialogs/keyconcepts/#high-cardinality).
  The newly created log streams can be inspected in logs - see [these docs](https://docs.victoriametrics.com/victorialogs/#logging-new-streams).
