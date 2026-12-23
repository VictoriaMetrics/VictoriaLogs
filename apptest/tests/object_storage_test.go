package tests

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

func TestVLSingleObjectStorageOffloadAndQuery(t *testing.T) {
	tmpDir := t.TempDir()

	rustfs, ok := apptest.TryStartRustfs(t, "rustfs")
	if !ok {
		t.Skip("skipping: ../../bin/rustfs not found")
	}

	tc := apptest.NewTestCase(t)
	defer tc.Stop()

	twoDaysAgo := time.Now().UTC().AddDate(0, 0, -2)
	ts := twoDaysAgo.Format("2006-01-02T15:04:05Z")

	records := []string{
		fmt.Sprintf(`{"_msg":"offload-test","_time":%q,"host":"web1"}`, ts),
		fmt.Sprintf(`{"_msg":"offload-test","_time":%q,"host":"web2"}`, ts),
	}

	vl1StoragePath := filepath.Join(tmpDir, "vl1")
	vl1 := tc.MustStartVlsingle("vl1", []string{"-retentionPeriod=100y", "-storageDataPath=" + vl1StoragePath})
	vl1.JSONLineWrite(t, records, apptest.IngestOpts{})
	vl1.ForceFlush(t)
	tc.StopApp("vl1")

	vl2CachePath := filepath.Join(tmpDir, "cache2")
	vl2Flags := append(rustfs.OffloadFlags(),
		fmt.Sprintf("-storageDataPath=%s", vl1StoragePath),
		fmt.Sprintf("-offload.cache.path=%s", vl2CachePath),
		"-retentionPeriod=100y",
	)
	vl2 := tc.MustStartVlsingle("vl2", vl2Flags)

	wantLines := []string{
		fmt.Sprintf(`{"_msg":"offload-test","_stream":"{}","_time":%q,"host":"web1"}`, ts),
		fmt.Sprintf(`{"_msg":"offload-test","_stream":"{}","_time":%q,"host":"web2"}`, ts),
	}
	want := &apptest.LogsQLQueryResponse{LogLines: wantLines}

	var got *apptest.LogsQLQueryResponse
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		got = vl2.LogsQLQuery(t, "offload-test", apptest.QueryOpts{})
		if len(got.LogLines) == len(records) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	assertLogsQLResponseEqual(t, got, want)

	rustfs.WaitForObject(t, "partitions/"+twoDaysAgo.Format("20060102")+"/datadb/parts.json")
	tc.StopApp("vl2")

	vl3CachePath := filepath.Join(tmpDir, "cache3")
	vl3StoragePath := filepath.Join(tmpDir, "vl3")
	mustCopyInstanceID(t, vl1StoragePath, vl3StoragePath)
	vl3Flags := append(rustfs.OffloadFlags(),
		fmt.Sprintf("-storageDataPath=%s", vl3StoragePath),
		fmt.Sprintf("-offload.cache.path=%s", vl3CachePath),
		"-retentionPeriod=100y",
	)
	vl3 := tc.MustStartVlsingle("vl3", vl3Flags)

	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		got = vl3.LogsQLQuery(t, "offload-test", apptest.QueryOpts{})
		if len(got.LogLines) == len(records) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	assertLogsQLResponseEqual(t, got, want)
}

func TestVLSingleObjectStorageReadAfterRestart(t *testing.T) {
	tmpDir := t.TempDir()

	rustfs, ok := apptest.TryStartRustfs(t, "rustfs")
	if !ok {
		t.Skip("skipping: ../../bin/rustfs not found")
	}

	tc := apptest.NewTestCase(t)
	defer tc.Stop()

	twoDaysAgo := time.Now().UTC().AddDate(0, 0, -2)
	ts := twoDaysAgo.Format("2006-01-02T15:04:05Z")

	records := []string{
		fmt.Sprintf(`{"_msg":"restart-test","_time":%q,"svc":"a"}`, ts),
		fmt.Sprintf(`{"_msg":"restart-test","_time":%q,"svc":"b"}`, ts),
		fmt.Sprintf(`{"_msg":"restart-test","_time":%q,"svc":"c"}`, ts),
	}

	vl1StoragePath := filepath.Join(tmpDir, "vl1")
	vl1 := tc.MustStartVlsingle("vl1", []string{"-retentionPeriod=100y", "-storageDataPath=" + vl1StoragePath})
	vl1.JSONLineWrite(t, records, apptest.IngestOpts{})
	vl1.ForceFlush(t)
	tc.StopApp("vl1")

	offloadFlags := rustfs.OffloadFlags()

	vl2Flags := append(offloadFlags,
		fmt.Sprintf("-storageDataPath=%s", vl1StoragePath),
		fmt.Sprintf("-offload.cache.path=%s", filepath.Join(tmpDir, "cache2")),
		"-retentionPeriod=100y",
	)
	vl2 := tc.MustStartVlsingle("vl2", vl2Flags)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if got := vl2.LogsQLQuery(t, "restart-test", apptest.QueryOpts{}); len(got.LogLines) == len(records) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	rustfs.WaitForObject(t, "partitions/"+twoDaysAgo.Format("20060102")+"/datadb/parts.json")
	tc.StopApp("vl2")

	for i := range 3 {
		vl3StoragePath := filepath.Join(tmpDir, fmt.Sprintf("vl3-%d", i))
		mustCopyInstanceID(t, vl1StoragePath, vl3StoragePath)
		vl3Flags := append(offloadFlags,
			fmt.Sprintf("-storageDataPath=%s", vl3StoragePath),
			fmt.Sprintf("-offload.cache.path=%s", filepath.Join(tmpDir, fmt.Sprintf("cache3-%d", i))),
			"-retentionPeriod=100y",
		)
		instance := fmt.Sprintf("vl3-%d", i)
		vl3 := tc.MustStartVlsingle(instance, vl3Flags)

		wantLines := []string{
			fmt.Sprintf(`{"_msg":"restart-test","_stream":"{}","_time":%q,"svc":"a"}`, ts),
			fmt.Sprintf(`{"_msg":"restart-test","_stream":"{}","_time":%q,"svc":"b"}`, ts),
			fmt.Sprintf(`{"_msg":"restart-test","_stream":"{}","_time":%q,"svc":"c"}`, ts),
		}
		want := &apptest.LogsQLQueryResponse{LogLines: wantLines}

		var got *apptest.LogsQLQueryResponse
		deadline = time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			got = vl3.LogsQLQuery(t, "restart-test", apptest.QueryOpts{})
			if len(got.LogLines) == len(records) {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		assertLogsQLResponseEqual(t, got, want)
		tc.StopApp(instance)
	}
}

func mustCopyInstanceID(t *testing.T, srcStoragePath, dstStoragePath string) {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(srcStoragePath, "instance_id"))
	if err != nil {
		t.Fatalf("cannot read instance id: %s", err)
	}
	if err := os.MkdirAll(dstStoragePath, 0o755); err != nil {
		t.Fatalf("cannot create %q: %s", dstStoragePath, err)
	}
	if err := os.WriteFile(filepath.Join(dstStoragePath, "instance_id"), data, 0o600); err != nil {
		t.Fatalf("cannot write instance id: %s", err)
	}
}
