# Benchmarks

This directory helps developers do manual performance checks with production-like data and disks.

## Datasets

These datasets cover various production-like scenarios.
Every dataset except `gharchive-small` takes about 100 GB on disk, so it does not fit in RAM on a typical machine.

| Dataset | Logs | Time range | Days | Streams | Logs count | Size on disk |
|---|---|---|---|---|---|---|
| `gharchive` | [GitHub events](https://www.gharchive.org/) | 2025-05-01 to 2025-05-25 | 25 | 15 | 129,478,811 | 98.9 GB |
| `gharchive-small` | GitHub events | 2025-05-25 | 1 | 15 | 3,441,683 | 2.3 GB |
| `multi-days` | [logs-benchmark](https://github.com/VictoriaMetrics/logs-benchmark) generator | 2025-05-01 to 2025-05-25 | 25 | 5000 | 1,548,720,000 | 97.5 GB |
| `dense-streams` | logs-benchmark generator | 2025-05-23 to 2025-05-25 | 3 | 5000 | 1,729,123,200 | 103.0 GB |
| `more-streams` | logs-benchmark generator | 2025-05-23 to 2025-05-25 | 3 | 20000 | 1,557,792,000 | 104.1 GB |

- `gharchive`: real field values and nested JSON. Its streams differ a lot in size, events have no message, and an event is much bigger than a typical application log.
- `gharchive-small`: the last day of `gharchive`. It builds in a few minutes, so use it for quick checks.
- `multi-days`: a quiet cluster of 125 hosts with 40 apps each. Use it for queries over many partitions, such as finding the day when an error first appeared.
- `dense-streams`: the same cluster as `multi-days`, but under much heavier load. Use it for incident investigation on recent data, such as finding all the errors of one app in the last hour.
- `more-streams`: a cluster 4x bigger. Use it when the number of streams may affect query performance.

### Build a dataset

Every dataset has its own `make` command. Run it from the repository root:

```sh
make benchmark-dataset-gharchive
make benchmark-dataset-gharchive-small
make benchmark-dataset-multi-days
make benchmark-dataset-dense-streams
make benchmark-dataset-more-streams
```

- The command builds `bin/victoria-logs` from the current checkout and uses it to ingest the logs.
- After the ingestion, it waits until all the background merges finish and verifies the number of ingested logs.
- Every dataset except `gharchive-small` needs about 150 GB of free disk space during the ingestion, but only about 100 GB once it is built.
- These commands can be run at the same time.

The command accepts these variables:

- `DATA_DIR`: the parent directory for the data. The default is `benchmarks/datasets`.
- `PORT`: the port of the started VictoriaLogs. The default is 9430 for `gharchive`, 9434 for `gharchive-small`, 9431 for `multi-days`, 9432 for `dense-streams` and 9433 for `more-streams`.

For example:

```sh
make benchmark-dataset-dense-streams DATA_DIR=/mnt/big-disk
```

To build a dataset again, delete its directory first.

### Use a dataset in a benchmark

```go
func BenchmarkQuery(b *testing.B) {
	s := logstorage.MustOpenStorage("/abs/path/to/benchmarks/datasets/multi-days", &logstorage.StorageConfig{
		Retention: 100 * 365 * 24 * time.Hour, // 100 years, so the old logs are not deleted
	})
	defer s.MustClose()

	q, err := logstorage.ParseQuery(`_time:[2025-05-25T00:00:00Z, 2025-05-26T00:00:00Z) | sort by (_time desc) limit 100`)
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		qctx := logstorage.NewQueryContext(context.Background(), &logstorage.QueryStats{}, []logstorage.TenantID{{}}, q, false, nil)
		if err := s.RunQuery(qctx, func(_ uint, _ *logstorage.DataBlock) {}); err != nil {
			b.Fatal(err)
		}
	}
}
```

- Use an absolute path, since `go test` runs in the package directory.
- The logs belong to the default tenant, `{}`.

### `gharchive` and `gharchive-small`

Every log is one [GitHub event](https://docs.github.com/en/rest/using-the-rest-api/github-event-types).
The stream field is `type`, such as `PushEvent`.
Other fields include `actor.login`, `repo.name` and `payload.*`. Events have no message, so `_msg` holds the same placeholder text in every log.
VictoriaLogs skips the few events longer than 256 KB, the default `-insert.maxLineSizeBytes`.

A sample log:

```json
{
  "_msg": "missing _msg field; see https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field",
  "_stream": "{type=\"PushEvent\"}",
  "_time": "2025-05-20T12:03:27Z",
  "actor.avatar_url": "https://avatars.githubusercontent.com/u/41898282?",
  "actor.display_login": "github-actions",
  "actor.id": "41898282",
  "actor.login": "github-actions[bot]",
  "actor.url": "https://api.github.com/users/github-actions[bot]",
  "id": "49926387636",
  "org.avatar_url": "https://avatars.githubusercontent.com/u/32438672?",
  "org.id": "32438672",
  "org.login": "cppalliance",
  "org.url": "https://api.github.com/orgs/cppalliance",
  "payload.before": "1b386594506559e730848649449c2d151f3647dd",
  "payload.commits": "[{\"sha\":\"bede03886d664fae439371f87107afeaf577757d\",\"author\":{\"email\":\"cppal-commitbot@example.com\",\"name\":\"cppal-commitbot\"},\"message\":\"Update math from develop\",\"distinct\":true,\"url\":\"https://api.github.com/repos/cppalliance/boost/commits/bede03886d664fae439371f87107afeaf577757d\"}]",
  "payload.distinct_size": "1",
  "payload.head": "bede03886d664fae439371f87107afeaf577757d",
  "payload.push_id": "24402532594",
  "payload.ref": "refs/heads/develop",
  "payload.repository_id": "617641534",
  "payload.size": "1",
  "public": "true",
  "repo.id": "617641534",
  "repo.name": "cppalliance/boost",
  "repo.url": "https://api.github.com/repos/cppalliance/boost",
  "type": "PushEvent"
}
```

```logsql
_time:[2025-05-01T00:00:00Z, 2025-05-26T00:00:00Z) | stats by (type) count()
_time:[2025-05-25T00:00:00Z, 2025-05-26T00:00:00Z) {type="PushEvent"} | stats by (repo.name) count() n | sort by (n desc) limit 10
_time:[2025-05-01T00:00:00Z, 2025-05-26T00:00:00Z) repo.name:="kubernetes/kubernetes" | sort by (_time desc) limit 100
```

### `multi-days`, `dense-streams` and `more-streams`

Every log is an application log line with 30 to 40 fields.
The stream fields are `host` and `app`. Every log also has `level` and `_msg`.
Other fields depend on the app, for example `status`, `method`, `path` and `duration_ms`.

A sample log:

```json
{
  "_msg": "We need to bundle the online COM hard drive!",
  "_stream": "{app=\"pughad-39\",host=\"turkey-23\"}",
  "_time": "2025-05-01T00:00:00.001262626Z",
  "app": "pughad-39",
  "app_version": "4.2.0",
  "autoscaler": "hpa",
  "backup_policy": "hourly",
  "bytes_sent": "16722",
  "cache_status": "hit",
  "component": "scheduler",
  "compression": "gzip",
  "content_type": "text/html",
  "duration_ms": "2434",
  "feature_set": "extended",
  "host": "turkey-23",
  "image_digest": "91d04b7f",
  "ingress_class": "traefik",
  "instance_type": "e2-standard-8",
  "ip": "150.26.224.13",
  "level": "info",
  "memory_request": "1Gi",
  "method": "DELETE",
  "on_call": "platform-primary",
  "os_image": "cos-113-lts",
  "part_of": "identity",
  "path": "/bricks-and-clicks/next-generation/visionary",
  "priority_class": "system-high",
  "qos_class": "Guaranteed",
  "referer": "https://www.productincentivize.org/partnerships",
  "release_channel": "stable",
  "replicas": "2",
  "request_id": "56c465d2-0146-4802-bfbc-da11639f9f36",
  "sdk_version": "otel-1.30.0",
  "sla_tier": "bronze",
  "span_id": "1af47def926d4f64",
  "status": "200",
  "team": "media",
  "tls_version": "TLSv1.3",
  "user_id": "-",
  "vcs_branch": "release-2.1",
  "zone": "europe-west1-c"
}
```

```logsql
_time:[2025-05-23T00:00:00Z, 2025-05-26T00:00:00Z) | stats by (level) count()
_time:[2025-05-25T00:00:00Z, 2025-05-26T00:00:00Z) level:error | sort by (_time desc) limit 100
_time:[2025-05-23T00:00:00Z, 2025-05-26T00:00:00Z) status:500 | stats by (app) count() n | sort by (n desc) limit 10
```

## Simulate production disk

If a benchmark measures disk reads, take these two things into account to get realistic numbers:

1. A local NVMe disk is much faster than the network disk of a cloud VM. See below how to slow down reads from a local disk.
2. To measure a cold query, drop the page cache and run the query only once per process, with `-test.benchtime=1x`.

### Linux

Drop the page cache before every run:

```sh
sync && echo 3 | sudo tee /proc/sys/vm/drop_caches
```

Then run the benchmark with read limits. These values limit reads to 140 MB/s and 3000 IOPS, the baseline of a Hyperdisk Balanced disk on Google Cloud:

```sh
go test -c -o bench.test ./path/to/package
sudo systemd-run --scope --uid=$USER \
	-p "IOReadBandwidthMax=/path/to/datasets 140M" \
	-p "IOReadIOPSMax=/path/to/datasets 3000" \
	./bench.test -test.run='^$' -test.bench=BenchmarkQuery -test.benchtime=1x
```

- Every read from a cloud disk goes over the network, which takes extra time. The limits do not simulate this delay, so a query may run faster than on a real cloud disk.
- A cloud disk usually uses ext4, where Linux reads up to 128 KB of a file in advance. On btrfs it reads up to 4 MB in advance, which takes fewer disk reads, so a query may run faster than on a real cloud disk. If the datasets are on btrfs, lower this size to 128 KB: `echo 128 | sudo tee /sys/class/bdi/btrfs-*/read_ahead_kb`.

### macOS

There is no reliable way to simulate a cloud disk on macOS.
If a benchmark measures disk reads, run it in a Linux VM and follow the Linux instructions above.

Run a benchmark directly on macOS only if its results do not depend on the disk speed, for example:

- Warm queries, which read the data from the page cache.
- Benchmarks of a single function.
- Comparing the number of processed blocks or the amount of data read between two versions.
