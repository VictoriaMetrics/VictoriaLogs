#!/usr/bin/env bash
#
# Builds one benchmark dataset.
#
# Usage: build_dataset.sh <gharchive|gharchive-small|multi-days|dense-streams|more-streams>
#
# Environment variables:
#   PORT      the port of the started bin/victoria-logs
#   DATA_DIR  the parent directory for the data

set -euo pipefail

dataset=${1:-}

# All the datasets lie in May 2025, so days are plain day-of-month numbers.
# end_day is excluded. expected_logs detects lost or extra logs after the build.
case $dataset in
gharchive)
	first_day=1 end_day=26 default_port=9430 expected_logs=129478811 ;;
gharchive-small)
	first_day=25 end_day=26 default_port=9434 expected_logs=3441683 ;;
multi-days)
	first_day=1 end_day=26 default_port=9431 hosts=125 rate=717 expected_logs=1548720000 ;;
dense-streams)
	first_day=23 end_day=26 default_port=9432 hosts=125 rate=6671 expected_logs=1729123200 ;;
more-streams)
	first_day=23 end_day=26 default_port=9433 hosts=500 rate=6010 expected_logs=1557792000 ;;
*)
	echo "usage: $0 <gharchive|gharchive-small|multi-days|dense-streams|more-streams>" >&2
	exit 2 ;;
esac
start_time=$(printf "2025-05-%02dT00:00:00Z" "$first_day")
end_time=$(printf "2025-05-%02dT00:00:00Z" "$end_day")

log() {
	echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $dataset: $*" >&2
}

fail() {
	log "ERROR: $*"
	exit 1
}

cleanup() {
	if [ -n "${tmp_dir:-}" ]; then
		rm -rf "$tmp_dir"
	fi
	if [ -n "${vl_pid:-}" ]; then
		kill "$vl_pid" 2>/dev/null || true
		wait "$vl_pid" || true
	fi
}
trap cleanup EXIT

start_victoria_logs() {
	data_dir=${DATA_DIR:-benchmarks/datasets}/$dataset
	local port=${PORT:-$default_port}
	if [ -e "$data_dir" ]; then
		fail "$data_dir already exists; delete it to build the dataset again"
	fi
	[ -x bin/victoria-logs ] || fail "bin/victoria-logs is missing; run 'make victoria-logs'"

	addr=http://127.0.0.1:$port
	if (echo >"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
		fail "port $port is already in use; set PORT to another port"
	fi

	mkdir -p "$data_dir"
	log "starting bin/victoria-logs on port $port with data in $data_dir"
	# The datasets lie in the past, so a long retention keeps them from being deleted.
	serve_args=(-storageDataPath="$data_dir" -retentionPeriod=100y -httpListenAddr="127.0.0.1:$port")
	bin/victoria-logs "${serve_args[@]}" >"$data_dir.log" 2>&1 &
	vl_pid=$!
	until curl -fs "$addr/health" >/dev/null; do
		kill -0 "$vl_pid" 2>/dev/null || fail "bin/victoria-logs has stopped; see $data_dir.log"
		sleep 1
	done
}

# ingest_gharchive sends GitHub events from https://www.gharchive.org/ to VictoriaLogs.
# Hours are sent one by one in time order, as logs arrive in production,
# so every on-disk part covers a short time range, as in production.
# Every file is downloaded and checked before sending, since a truncated file is ingested partially.
ingest_gharchive() {
	tmp_dir=$(mktemp -d)
	local file=$tmp_dir/events.json.gz day hour url
	for day in $(seq -f %02g "$first_day" $((end_day - 1))); do
		log "ingesting GitHub events for 2025-05-$day"
		for hour in $(seq 0 23); do
			url=https://data.gharchive.org/2025-05-$day-$hour.json.gz
			curl -fsS --retry 5 --retry-all-errors -o "$file" "$url" || fail "cannot download $url"
			gzip -t "$file" || fail "$url is corrupted"
			curl -fsS -X POST -H "Content-Encoding: gzip" -T "$file" \
				"$addr/insert/jsonline?_time_field=created_at&_stream_fields=type" || fail "cannot ingest $url"
		done
	done
}

# ingest_logs_benchmark generates logs with https://github.com/VictoriaMetrics/logs-benchmark .
# The version and the generator flags are fixed, since changing any of them changes the logs.
ingest_logs_benchmark() {
	go run github.com/VictoriaMetrics/logs-benchmark/cmd/bench@7f1a6921b2abcc82b14ca98f4bb24ad0abe6a732 \
		-role=writer -systemName=victorialogs -systemType=victorialogs -systemAddr="$addr" \
		-httpListenAddr=127.0.0.1:0 \
		-seed=1 -generators=8 -hosts="$hosts" -apps=40 -rate="$rate" \
		-backfillStart="$start_time" -backfillEnd="$end_time" ||
		fail "cannot generate logs; the dataset is incomplete"
}

# active_merges prints the number of running background merges.
active_merges() {
	curl -fsS "$addr/metrics" | awk '/^vl_active_merges\{/ { n += $NF } END { print n + 0 }'
}

# wait_for_merges waits until VictoriaLogs finishes merging the ingested data, so a benchmark
# does not compete with background merges. A merge may start right after another one ends,
# so there must be no merges on two checks in a row.
wait_for_merges() {
	local merges idle_checks=0
	while [ "$idle_checks" -lt 2 ]; do
		sleep 10
		merges=$(active_merges)
		if [ "$merges" = 0 ]; then
			idle_checks=$((idle_checks + 1))
		else
			idle_checks=0
		fi
	done
}

start_victoria_logs

log "ingesting logs on [$start_time, $end_time) into $addr"
case $dataset in
gharchive*) ingest_gharchive ;;
*) ingest_logs_benchmark ;;
esac

log "waiting for background merges"
wait_for_merges

logs=$(curl -fsS "$addr/select/logsql/query" \
	--data-urlencode "query=_time:[$start_time, $end_time) | count() logs" | sed 's/[^0-9]//g')
[ "$logs" = "$expected_logs" ] || fail "VictoriaLogs has $logs logs instead of $expected_logs"
log "done in $((SECONDS / 60)) minutes: $logs logs on [$start_time, $end_time)"
log "$(du -sk "$data_dir" | awk '{printf "%.1f GB", $1 * 1024 / 1e9}') on disk; query it with:"
log "bin/victoria-logs ${serve_args[*]}"
