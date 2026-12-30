package tests

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/apptest"
)

func TestObjectStorageOffloadAndQuery(t *testing.T) {
	testSingleAndClusterWithStart(t, func(t *testing.T, tc *apptest.TestCase, start startVlinstance) {
		testObjectStorage(t, tc, start, "offload-test", 1)
	})
}

func TestObjectStorageReadAfterRestart(t *testing.T) {
	testSingleAndClusterWithStart(t, func(t *testing.T, tc *apptest.TestCase, start startVlinstance) {
		testObjectStorage(t, tc, start, "restart-test", 3)
	})
}

// testObjectStorage verifies that the partitions offloaded to RustFS are queried by reads fresh instances without local data.
//
// Every storage node offloads to its own prefix, since the destination belongs to a single storage instance.
func testObjectStorage(t *testing.T, tc *apptest.TestCase, startVl startVlinstance, msg string, reads int) {
	rustfs, ok := apptest.TryStartRustfs(t, "rustfs")
	if !ok {
		t.Skip("skipping: ../../bin/rustfs not found")
	}

	tmpDir := t.TempDir()
	hosts := []string{"web1", "web2"}
	var nodes int
	twoDaysAgo := time.Now().UTC().AddDate(0, 0, -2)
	ts := twoDaysAgo.Format("2006-01-02T15:04:05Z")

	nodeDir := func(dir string, node int) string {
		return filepath.Join(tmpDir, dir, fmt.Sprintf("node-%d", node))
	}
	start := func(instance, dir string, offload bool) *apptest.Vlinstance {
		flags := func(node int) []string {
			flags := []string{"-storageDataPath=" + nodeDir(dir, node)}
			if offload {
				flags = append(flags, rustfs.OffloadFlags(fmt.Sprintf("node-%d", node))...)
				flags = append(flags, "-offload.cache.path="+nodeDir(dir+"-cache", node))
			}
			return flags
		}
		return startVl(instance, flags)
	}
	copyInstanceIDs := func(srcDir, dstDir string) {
		t.Helper()

		for node := range nodes {
			dst := nodeDir(dstDir, node)
			data, err := os.ReadFile(filepath.Join(nodeDir(srcDir, node), "instance_id"))
			if err != nil {
				t.Fatalf("cannot read instance id: %s", err)
			}
			if err := os.MkdirAll(dst, 0o755); err != nil {
				t.Fatalf("cannot create %q: %s", dst, err)
			}
			if err := os.WriteFile(filepath.Join(dst, "instance_id"), data, 0o600); err != nil {
				t.Fatalf("cannot write instance id: %s", err)
			}
		}
	}
	assertQuery := func(sut *apptest.Vlinstance) {
		t.Helper()

		want := &apptest.LogsQLQueryResponse{}
		for node := range sut.StorageNodes() {
			for _, host := range hosts {
				want.LogLines = append(want.LogLines,
					fmt.Sprintf(`{"_msg":%q,"_stream":"{}","_time":%q,"host":%q,"node":"%d"}`, msg, ts, host, node))
			}
		}
		assertLogsQLResponseEventually(tc, func() *apptest.LogsQLQueryResponse {
			return sut.LogsQLQuery(t, msg, apptest.QueryOpts{})
		}, want)
	}

	// Write distinct records directly to every storage node, so each of them has a partition to offload.
	vl1 := start("vl1", "vl1", false)
	nodes = len(vl1.StorageNodes())
	for node, storage := range vl1.StorageNodes() {
		var records []string
		for _, host := range hosts {
			records = append(records, fmt.Sprintf(`{"_msg":%q,"_time":%q,"host":%q,"node":"%d"}`, msg, ts, host, node))
		}
		storage.JSONLineWrite(t, records, apptest.IngestOpts{})
		storage.ForceFlush(t)
	}
	tc.StopApp("vl1")

	vl2 := start("vl2", "vl1", true)
	assertQuery(vl2)

	// A storage node interrupts unfinished uploads on shutdown, so wait until the partitions are offloaded.
	for node := range nodes {
		key := path.Join(fmt.Sprintf("node-%d", node), "partitions", twoDaysAgo.Format("20060102"), "datadb", "parts.json")
		rustfs.WaitForObject(t, key)
	}
	tc.StopApp("vl2")

	for i := range reads {
		instance := fmt.Sprintf("vl3-%d", i)
		copyInstanceIDs("vl1", instance)
		assertQuery(start(instance, instance, true))
		tc.StopApp(instance)
	}
}
