package kubernetescollector

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestProcessor(t *testing.T) {
	f := func(in []string, resultsExpected []string) {
		t.Helper()

		storage := newTestLogRowsStorage()
		metadataFields := getMetadataFields(node{}, namespace{}, pod{}, containerStatus{})
		proc := newLogFileProcessor(storage, metadataFields)

		for _, s := range in {
			proc.TryAddLine([]byte(s))
		}

		expected := strings.Join(resultsExpected, "\n")
		if err := storage.verify(expected); err != nil {
			t.Fatalf("unexpected result: %s", err)
		}
	}

	// Full line
	in := []string{`2025-10-16T15:37:36.330062387Z stderr F foo bar`}
	expectedContents := []string{`{"_msg":"foo bar","_stream":"{}","_time":"2025-10-16T15:37:36.330062387Z","output_stream":"stderr"}`}
	f(in, expectedContents)

	// Multiple full lines
	in = []string{
		`2025-10-16T15:37:36.1Z stderr F foo`,
		`2025-10-16T15:37:36.2Z stderr F bar`,
		`2025-10-16T15:37:36.3Z stderr F buz`,
		`2025-10-16T15:37:36.4Z stderr F ping`,
		`2025-10-16T15:37:36.5Z stderr F pong`,
	}
	expectedContents = []string{
		`{"_msg":"foo","_stream":"{}","_time":"2025-10-16T15:37:36.1Z","output_stream":"stderr"}`,
		`{"_msg":"bar","_stream":"{}","_time":"2025-10-16T15:37:36.2Z","output_stream":"stderr"}`,
		`{"_msg":"buz","_stream":"{}","_time":"2025-10-16T15:37:36.3Z","output_stream":"stderr"}`,
		`{"_msg":"ping","_stream":"{}","_time":"2025-10-16T15:37:36.4Z","output_stream":"stderr"}`,
		`{"_msg":"pong","_stream":"{}","_time":"2025-10-16T15:37:36.5Z","output_stream":"stderr"}`,
	}
	f(in, expectedContents)

	// Partial line
	in = []string{
		`2025-10-16T15:37:36Z stderr P foo`,
		`2025-10-16T15:37:36.330062387Z stderr F bar`,
	}
	expectedContents = []string{`{"_msg":"foobar","_stream":"{}","_time":"2025-10-16T15:37:36.330062387Z","output_stream":"stderr"}`}
	f(in, expectedContents)

	// Mixed full and partial lines
	in = []string{
		`2025-10-16T15:37:36Z stderr P foo`,
		`2025-10-16T15:37:36Z stderr P bar`,
		`2025-10-16T15:37:36.330062387Z stderr F buz`,
		`2025-10-16T15:37:36.4Z stderr F ping`,
		`2025-10-16T15:37:36Z stderr P pong`,
		`2025-10-16T15:37:36.5Z stderr F last`,
	}
	expectedContents = []string{
		`{"_msg":"foobarbuz","_stream":"{}","_time":"2025-10-16T15:37:36.330062387Z","output_stream":"stderr"}`,
		`{"_msg":"ping","_stream":"{}","_time":"2025-10-16T15:37:36.4Z","output_stream":"stderr"}`,
		`{"_msg":"ponglast","_stream":"{}","_time":"2025-10-16T15:37:36.5Z","output_stream":"stderr"}`,
	}
	f(in, expectedContents)

	// Interleaved streams must keep independent partial state.
	in = []string{
		`2025-10-16T15:37:36.1Z stdout P 1`,
		`2025-10-16T15:37:36.2Z stderr F 2`,
		`2025-10-16T15:37:36.3Z stdout P 3`,
		`2025-10-16T15:37:36.4Z stdout F 4`,
	}
	expectedContents = []string{
		`{"_msg":"2","_stream":"{}","_time":"2025-10-16T15:37:36.2Z","output_stream":"stderr"}`,
		`{"_msg":"134","_stream":"{}","_time":"2025-10-16T15:37:36.4Z","output_stream":"stdout"}`,
	}
	f(in, expectedContents)

	// Max log line size
	firstLine := strings.Repeat("a", maxLogLineSize/2-len("2025-10-16T15:37:36Z stderr P "))
	secondLine := strings.Repeat("b", maxLogLineSize/2-len("2025-10-16T15:37:36.330062387Z stderr F ")-25)
	in = []string{
		`2025-10-16T15:37:36Z stderr P ` + firstLine,
		`2025-10-16T15:37:36.330062387Z stderr F ` + secondLine,
	}
	expectedContents = []string{
		fmt.Sprintf(`{"_msg":%q,"_stream":"{}","_time":"2025-10-16T15:37:36.330062387Z","output_stream":"stderr"}`, firstLine+secondLine),
	}
	f(in, expectedContents)

	// Too long partial line
	in = []string{
		`2025-10-16T15:37:36Z stderr P ` + strings.Repeat("a", maxLogLineSize),
		`2025-10-16T15:37:36.330062387Z stderr F ` + strings.Repeat("b", maxLogLineSize),
		`2025-10-16T15:37:36.4Z stderr F complete line`,
	}
	expectedContents = []string{`{"_msg":"complete line","_stream":"{}","_time":"2025-10-16T15:37:36.4Z","output_stream":"stderr"}`}
	f(in, expectedContents)

	// Empty line
	in = []string{
		`2025-10-16T15:37:36Z stderr F `,
	}
	expectedContents = []string{}
	f(in, expectedContents)

	// Test driver json-file
	in = []string{
		`{"log":"foo\tbar","stream":"stderr","time":"2025-10-16T15:37:36.330062387Z"}`,
	}
	expectedContents = []string{`{"_msg":"foo\tbar","_stream":"{}","_time":"2025-10-16T15:37:36.330062387Z","output_stream":"stderr"}`}
	f(in, expectedContents)

	// vlagent must use the CR timestamp for klog
	in = []string{
		`2025-10-16T15:37:36Z stderr F I1215 07:34:12.017826       94 serving.go:374] foobar`,
	}
	expectedContents = []string{
		`{"_msg":"foobar","_stream":"{}","_time":"2025-10-16T15:37:36Z","level":"INFO","output_stream":"stderr","source_line":"serving.go:374","thread_id":"94"}`,
	}
	f(in, expectedContents)
}

func TestProcessorOverwriteMetadata(t *testing.T) {
	storage := newTestLogRowsStorage()

	node := node{}
	namespace := namespace{}
	pod := pod{Metadata: objectMeta{
		Name: "foobar",
		Labels: map[string]string{
			"baz": "123",
		},
	}}
	status := containerStatus{Name: "test_container", ContainerID: "12345"}
	metadataFields := getMetadataFields(node, namespace, pod, status)
	proc := newLogFileProcessor(storage, metadataFields)

	const log = `2025-10-16T15:37:36Z stderr F {"_msg":"foo","kubernetes.container_name":"overwritten",` +
		`"kubernetes.pod_namespace":"overwritten","kubernetes.pod_labels.baz":"overwritten"}`
	const expect = `{"_msg":"foo","_stream":"{kubernetes.container_name=\"test_container\",kubernetes.pod_name=\"foobar\"}",` +
		`"_time":"2025-10-16T15:37:36Z","kubernetes.container_id":"12345","kubernetes.container_name":"test_container","kubernetes.pod_labels.baz":"123",` +
		`"kubernetes.pod_name":"foobar","output_stream":"stderr"}`

	proc.TryAddLine([]byte(log))
	if err := storage.verify(expect); err != nil {
		t.Fatalf("unexpected result: %s", err)
	}
}

func TestProcessorSetIdenticalTimestamps(t *testing.T) {
	f := func(timestamps, timestampsExpected []int64) {
		t.Helper()

		storage := newTestLogRowsStorage()
		metadataFields := getMetadataFields(node{}, namespace{}, pod{}, containerStatus{})
		proc := newLogFileProcessor(storage, metadataFields)
		for _, timestamp := range timestamps {
			timeStr := time.Unix(0, timestamp).UTC().Format(time.RFC3339Nano)
			line := fmt.Sprintf(`{"time":%q,"log":"foo","stream":"stderr"}`, timeStr)
			proc.TryAddLine([]byte(line))
		}

		var resultsExpected []string
		for _, timestamp := range timestampsExpected {
			timeStr := time.Unix(0, timestamp).UTC().Format(time.RFC3339Nano)
			result := fmt.Sprintf(`{"_msg":"foo","_stream":"{}","_time":%q,"output_stream":"stderr"}`, timeStr)
			resultsExpected = append(resultsExpected, result)
		}
		expected := strings.Join(resultsExpected, "\n")
		if err := storage.verify(expected); err != nil {
			t.Fatalf("unexpected result: %s", err)
		}
	}

	ts := time.Date(2026, 12, 9, 10, 0, 0, 5e8, time.UTC).UnixNano()
	const ms = 1e6
	const sec = 1e9

	// Distinct increasing timestamps are kept as is
	f([]int64{ts, ts + 1, ts + ms}, []int64{ts, ts + 1, ts + ms})

	// Identical timestamps
	f([]int64{ts, ts, ts}, []int64{ts, ts + 1, ts + 2})

	// Many identical timestamps
	var in, expected []int64
	for n := range int64(100) {
		in = append(in, ts)
		expected = append(expected, ts+n)
	}
	f(in, expected)

	// Identical timestamps followed by the timestamp, which is smaller than the previous raised timestamp
	f([]int64{ts, ts, ts, ts + 1}, []int64{ts, ts + 1, ts + 2, ts + 3})

	// Identical timestamps followed by bigger timestamp
	f([]int64{ts, ts, ts + ms}, []int64{ts, ts + 1, ts + ms})

	// Timestamp shifted back in time by less than maxTimestampShift
	f([]int64{ts, ts - ms + 1}, []int64{ts, ts + 1})

	// Timestamp shifted back in time by maxTimestampShift
	f([]int64{ts, ts - ms}, []int64{ts, ts - ms})

	// Timestamp shifted back in time by a second
	f([]int64{ts, ts - sec, ts - sec}, []int64{ts, ts - sec, ts - sec + 1})
}

func TestParseKlog(t *testing.T) {
	f := func(src, fieldsExpected string) {
		t.Helper()

		fields, ok := tryParseKlog(nil, src)
		if !ok {
			t.Fatalf("cannot parse klog line %q", src)
		}

		got := logstorage.MarshalFieldsToJSON(nil, fields)
		if string(got) != fieldsExpected {
			t.Fatalf("unexpected result\ngot:\n%s\nwant:\n%s", got, fieldsExpected)
		}
	}

	// Parse simple line
	in := `I1215 07:34:12.017826       94 serving.go:374] foobar`
	want := `{"level":"INFO","thread_id":"94","source_line":"serving.go:374","_msg":"foobar"}`
	f(in, want)

	// Parse multiple words
	in = `I1215 07:34:12.017826       24 serving.go:374] Generated self-signed cert (/tmp/apiserver.crt, /tmp/apiserver.key)`
	want = `{"level":"INFO","thread_id":"24","source_line":"serving.go:374","_msg":"Generated self-signed cert (/tmp/apiserver.crt, /tmp/apiserver.key)"}`
	f(in, want)

	// Parse key="value" pair
	in = `I1215 07:34:11.695645       42 controller.go:824] "Starting provisioner controller" component="rancher.io/local-path_local-path-provisioner-5cf85fd84d-bf8vk_626b5057-e081-4b71-9a19-5e371ae0211b"`
	want = `{"level":"INFO","thread_id":"42","source_line":"controller.go:824","_msg":"Starting provisioner controller","component":"rancher.io/local-path_local-path-provisioner-5cf85fd84d-bf8vk_626b5057-e081-4b71-9a19-5e371ae0211b"}`
	f(in, want)

	// Parse key="value" pairs
	in = `I1215 10:34:26.907803       1 server.go:191] "Failed probe" probe="metric-storage-ready" err="no metrics to serve"`
	want = `{"level":"INFO","thread_id":"1","source_line":"server.go:191","_msg":"Failed probe","probe":"metric-storage-ready","err":"no metrics to serve"}`
	f(in, want)

	// Parse quoted msg without additional fields
	in = `I1215 07:34:12.324492       1234 tlsconfig.go:240] "Starting DynamicServingCertificateController"`
	want = `{"level":"INFO","thread_id":"1234","source_line":"tlsconfig.go:240","_msg":"Starting DynamicServingCertificateController"}`
	f(in, want)
}

func TestParseKlogFailure(t *testing.T) {
	f := func(src string) {
		t.Helper()

		fields, ok := tryParseKlog(nil, src)
		if ok {
			got := logstorage.MarshalFieldsToJSON(nil, fields)
			t.Fatalf("unexpected success; got\n%s", got)
		}
	}

	// Empty line
	f(``)
	f(`   `)

	// Invalid timestamp
	f(`I foobar`)
	f(`Ifoobar`)
	f(`I1215 01:34:12.000000999 1 main.go:1] foo`)
	f(`I1215 01:34:12.000000`)
	f(`I1215 01:34:12.`)
	f(`I1215 01:34`)
	f(`I1215 01`)
	f(`I1215 `)
	f(`I1215`)
	f(`I12`)
	f(`I`)

	// Missing msg
	f(`I1215 07:34:12.017826       1 serving.go:374] `)
	f(`I1215 07:34:12.017826       1 serving.go:374]`)
	f(`I1215 07:34:12.017826       1 serving.go:374`)

	// Missing thread ID
	f(`I1215 07:34:12.017826`)
	f(`I1215 07:34:12.017826 `)
	f(`I1215 07:34:12.324492 1234tlsconfig.go:240] foo`)

	// Unfinished quoted msg
	f(`I1215 07:34:12.324492       1234 tlsconfig.go:240] "Starting`)

	// Unfinished key="value" pair
	f(`I1215 07:34:12.324309       1 configmap_cafile_content.go:202] "Starting controller" name="client-`)
}

func TestParseCRILine(t *testing.T) {
	f := func(line string, streamExpected stream, timestampExpected int64, partialExpected bool, contentExpected string) {
		t.Helper()
		criLine, err := parseCRILine([]byte(line))
		if err != nil {
			t.Fatalf("cannot parse CRI log line %q: %s", line, err)
		}
		if criLine.timestamp != timestampExpected {
			t.Fatalf("unexpected timestamp; got %d; want %d", criLine.timestamp, timestampExpected)
		}
		if criLine.stream != streamExpected {
			t.Fatalf("unexpected stream; got %q; want %q", criLine.stream, streamExpected)
		}
		if criLine.partial != partialExpected {
			t.Fatalf("unexpected partial; got %v; want %v", criLine.partial, partialExpected)
		}
		if string(criLine.content) != contentExpected {
			t.Fatalf("unexpected content; got %q; want %q", criLine.content, contentExpected)
		}
	}

	// Full line
	f(`2025-10-16T15:37:36.330062387Z stderr F foo bar`, streamStderr, 1760629056330062387, false, "foo bar")

	// Partial line
	f(`2025-10-16T15:37:36Z stdout P partial log line`, streamStdout, 1760629056000000000, true, "partial log line")

	// Empty content
	f(`2025-10-16T15:37:36Z stdout P `, streamStdout, 1760629056000000000, true, "")

	// Content with spaces
	f(`2025-10-16T15:37:36Z stdout F  `, streamStdout, 1760629056000000000, false, " ")
	f(`2025-10-16T15:37:36Z stdout F      `, streamStdout, 1760629056000000000, false, "     ")
}

// testLogRowsStorage implements insertutil.LogRowsStorage interface
type testLogRowsStorage struct {
	logRows []string
}

func newTestLogRowsStorage() *testLogRowsStorage {
	return &testLogRowsStorage{}
}

// MustAddRows implements insertutil.LogRowsStorage interface
func (s *testLogRowsStorage) MustAddRows(lr *logstorage.LogRows) {
	for i := range lr.RowsCount() {
		logRow := lr.GetRowString(i)
		s.logRows = append(s.logRows, logRow)
	}
}

// CanWriteData implements insertutil.LogRowsStorage interface
func (s *testLogRowsStorage) CanWriteData() error {
	return nil
}

func (s *testLogRowsStorage) verify(expected string) error {
	got := strings.Join(s.logRows, "\n")

	if got != expected {
		return fmt.Errorf("unexpected rows\ngot:\n%s\nwant:\n%s", got, expected)
	}
	return nil
}
