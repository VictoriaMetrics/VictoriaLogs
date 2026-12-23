package logstorage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/objectstorage"
)

func TestMustOpenRemotePartition(t *testing.T) {
	const rowsCount = 50
	objFS, partitionPath := buildRemotePartitionSnapshot(t, rowsCount)

	s := newTestStorageForRemote(t, objFS)
	pt, _ := mustOpenRemotePartition(s, partitionPath, false)
	defer mustClosePartition(pt)

	if got := getRemoteRowsCount(pt); got != uint64(rowsCount) {
		t.Fatalf("RowsCount: got %d; want %d", got, rowsCount)
	}

	var ps PartitionStats
	pt.updateStats(&ps)
	if got := ps.RowsCount(); got != 0 {
		t.Fatalf("remote partitions must be excluded from local stats; got RowsCount=%d", got)
	}
	if ps.DatadbStats.RemoteSizeBytes == 0 {
		t.Fatalf("DatadbStats.RemoteSizeBytes must be set for remote partitions")
	}
	if ps.IndexdbStats.RemoteSizeBytes == 0 {
		t.Fatalf("IndexdbStats.RemoteSizeBytes must be set for remote partitions")
	}
}

func TestMustOpenRemotePartitionManyParts(t *testing.T) {
	const rowsCount = 50
	const partsCount = 20

	objFS, partitionPath := buildRemotePartitionSnapshot(t, rowsCount)
	datadbPath := filepath.Join(partitionPath, datadbDirname)
	partsFile := filepath.Join(datadbPath, partsFilename)
	data, err := objFS.ReadFile(partsFile)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var partNames []string
	if err := json.Unmarshal(data, &partNames); err != nil {
		t.Fatalf("cannot parse parts.json: %v", err)
	}
	if len(partNames) != 1 {
		t.Fatalf("unexpected number of parts; got %d; want 1", len(partNames))
	}

	srcFiles, err := objFS.ListFilesRecursive(filepath.Join(datadbPath, partNames[0]))
	if err != nil {
		t.Fatalf("ListFilesRecursive: %v", err)
	}
	newPartNames := []string{partNames[0]}
	for i := 1; i < partsCount; i++ {
		newPartName := fmt.Sprintf("%s_%d", partNames[0], i)
		newPartNames = append(newPartNames, newPartName)
		for name := range srcFiles {
			b, err := objFS.ReadFile(filepath.Join(datadbPath, partNames[0], name))
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			objFS.mustSetFile(t, filepath.Join(datadbPath, newPartName, name), b)
		}
	}
	data, err = json.Marshal(newPartNames)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	objFS.mustSetFile(t, partsFile, data)

	s := newTestStorageForRemote(t, objFS)
	pt, ok := mustOpenRemotePartition(s, partitionPath, false)
	if !ok {
		t.Fatalf("the partition must be opened")
	}
	defer mustClosePartition(pt)

	var ps PartitionStats
	pt.ensureOpen()
	pt.ddb.updateStats(&ps.DatadbStats)
	if got, want := ps.RowsCount(), uint64(rowsCount*partsCount); got != want {
		t.Fatalf("RowsCount: got %d; want %d", got, want)
	}

	pws := append(append([]*partWrapper{}, pt.ddb.smallParts...), pt.ddb.bigParts...)
	if len(pws) != partsCount {
		t.Fatalf("unexpected number of opened parts; got %d; want %d", len(pws), partsCount)
	}
	for i, pw := range pws {
		if got, want := filepath.Base(pw.p.path), newPartNames[i]; got != want {
			t.Fatalf("unexpected part at position %d; got %q; want %q", i, got, want)
		}
	}
}

func TestLoadRemotePartitions(t *testing.T) {
	const rowsCount = 50
	objFS, _ := buildRemotePartitionSnapshot(t, rowsCount)

	s := newTestStorageForRemote(t, objFS)
	ptws := s.mustLoadRemotePartitions(func(int64) bool { return false })

	var found *partitionWrapper
	for _, ptw := range ptws {
		if ptw != nil {
			found = ptw
			break
		}
	}
	if found == nil {
		t.Fatal("no partitions loaded")
	}
	defer found.decRef()

	var ps PartitionStats
	found.pt.updateStats(&ps)
	if found.pt.isOpened.Load() {
		t.Fatalf("the partition must be opened lazily")
	}
	if ps.DatadbStats.RemoteSizeBytes == 0 {
		t.Fatalf("DatadbStats.RemoteSizeBytes must be available before the partition is opened")
	}
	if got := getRemoteRowsCount(found.pt); got != uint64(rowsCount) {
		t.Fatalf("RowsCount: got %d; want %d", got, rowsCount)
	}
}

func getRemoteRowsCount(pt *partition) uint64 {
	pt.ensureOpen()
	var ps PartitionStats
	pt.ddb.updateStats(&ps.DatadbStats)
	return ps.RowsCount()
}

func newTestStorageForRemote(t testing.TB, objFS objectstorage.FS) *Storage {
	t.Helper()
	filterStreamCache := newCache()
	streamIDCache := newCache()
	t.Cleanup(func() {
		filterStreamCache.MustStop()
		streamIDCache.MustStop()
	})
	return &Storage{
		flushInterval:     time.Second,
		filterStreamCache: filterStreamCache,
		streamIDCache:     streamIDCache,
		stopCh:            make(chan struct{}),
		objFS:             objFS,
	}
}

type remoteQueryStorage struct {
	s         *Storage
	tenantIDs []TenantID
	startNs   int64
	endNs     int64
}

func buildRemoteQueryStorage(t testing.TB, rowsCount int) *remoteQueryStorage {
	t.Helper()

	tenantID := TenantID{AccountID: 1, ProjectID: 1}
	yesterdayNs := (time.Now().UnixNano()/nsecsPerDay - 1) * nsecsPerDay

	localPath := t.TempDir()
	cfg := &StorageConfig{Retention: 48 * time.Hour}
	s := MustOpenStorage(localPath, cfg)

	streamTags := []string{"host"}
	lr := GetLogRows(streamTags, nil, nil, nil, "")
	for i := range rowsCount {
		lr.mustAdd(tenantID, yesterdayNs+int64(i)*int64(time.Second), []Field{
			{Name: "host", Value: "server1"},
			{Name: "_msg", Value: fmt.Sprintf("message %d", i)},
		})
	}
	s.MustAddRows(lr)
	PutLogRows(lr)
	s.DebugFlush()

	partitionName := getPartitionNameFromDay(yesterdayNs / nsecsPerDay)
	s.MustClose()

	localPartitionPath := filepath.Join(localPath, partitionsDirname, partitionName)
	remotePartitionPath := filepath.Join(partitionsDirname, partitionName)

	objFS := newTestObjectFS(t)
	err := filepath.WalkDir(localPartitionPath, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(localPartitionPath, p)
		objFS.mustSetFile(t, filepath.Join(remotePartitionPath, rel), data)
		return nil
	})
	if err != nil {
		t.Fatalf("walkDir: %v", err)
	}

	filterStreamCache := newCache()
	streamIDCache := newCache()
	rs := &Storage{
		flushInterval:     time.Second,
		filterStreamCache: filterStreamCache,
		streamIDCache:     streamIDCache,
		stopCh:            make(chan struct{}),
		objFS:             objFS,
	}

	ptws := rs.mustLoadRemotePartitions(func(int64) bool { return false })
	for _, ptw := range ptws {
		if ptw != nil {
			rs.partitions = append(rs.partitions, ptw)
		}
	}
	sortPartitions(rs.partitions)

	t.Cleanup(func() {
		for _, ptw := range rs.partitions {
			ptw.decRef()
		}
		filterStreamCache.MustStop()
		streamIDCache.MustStop()
	})

	return &remoteQueryStorage{
		s:         rs,
		tenantIDs: []TenantID{tenantID},
		startNs:   yesterdayNs,
		endNs:     yesterdayNs + nsecsPerDay - 1,
	}
}

func buildRemotePartitionSnapshot(t testing.TB, rowsCount int) (*testObjectFS, string) {
	t.Helper()

	localPath := t.TempDir()
	cfg := &StorageConfig{Retention: 48 * time.Hour}
	s := MustOpenStorage(localPath, cfg)

	lr := newTestLogRows(1, rowsCount, 0)
	yesterdayNs := (time.Now().UnixNano()/nsecsPerDay - 1) * nsecsPerDay
	for i := range lr.timestamps {
		lr.timestamps[i] = yesterdayNs + int64(i)*int64(time.Second)
	}
	s.MustAddRows(lr)
	s.DebugFlush()

	partitionName := getPartitionNameFromDay(yesterdayNs / nsecsPerDay)
	s.MustClose()

	localPartitionPath := filepath.Join(localPath, partitionsDirname, partitionName)
	remotePartitionPath := filepath.Join(partitionsDirname, partitionName)

	objFS := newTestObjectFS(t)
	err := filepath.WalkDir(localPartitionPath, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(localPartitionPath, p)
		objFS.mustSetFile(t, filepath.Join(remotePartitionPath, rel), data)
		return nil
	})
	if err != nil {
		t.Fatalf("walkDir: %v", err)
	}

	return objFS, remotePartitionPath
}

func TestUploadPartition(t *testing.T) {
	localDir := t.TempDir()
	files := map[string]string{
		"datadb/parts.json":       `["p1"]`,
		"datadb/p1/metadata.json": "meta",
		"datadb/p1/index.bin":     "index",
		"datadb/tmp/junk.bin":     "junk",
		"datadb/p2/index.bin":     "unlisted part",
		"indexdb/parts.json":      `["i1"]`,
		"indexdb/i1/items.bin":    "items",
		"snapshots/s1/file.bin":   "snapshot",
	}
	for name, data := range files {
		p := filepath.Join(localDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}

	objFS := newTestObjectFS(t)
	objFS.mustSetFile(t, "remote/datadb/p1/stale.bin", []byte("x"))
	objFS.mustSetFile(t, "remote/datadb/p1/index.bin", []byte("old"))
	datadbPartPaths := []string{filepath.Join(localDir, "datadb", "p1")}
	indexdbPartPaths := []string{filepath.Join(localDir, "indexdb", "i1")}
	if err := uploadPartition(nil, objFS, nil, localDir, "remote", datadbPartPaths, indexdbPartPaths); err != nil {
		t.Fatalf("uploadPartition: %v", err)
	}

	if n := len(objFS.writes); n == 0 || objFS.writes[n-1] != "remote/datadb/parts.json" {
		t.Fatalf("datadb parts.json must be uploaded last; got writes %q", objFS.writes)
	}

	got, err := objFS.ListFilesRecursive("remote")
	if err != nil {
		t.Fatalf("ListFilesRecursive: %v", err)
	}
	want := map[string]uint64{
		"datadb/parts.json":       uint64(len(files["datadb/parts.json"])),
		"datadb/p1/metadata.json": uint64(len(files["datadb/p1/metadata.json"])),
		"datadb/p1/index.bin":     uint64(len(files["datadb/p1/index.bin"])),
		"indexdb/parts.json":      uint64(len(files["indexdb/parts.json"])),
		"indexdb/i1/items.bin":    uint64(len(files["indexdb/i1/items.bin"])),
	}
	if len(got) != len(want) {
		t.Fatalf("unexpected uploaded files: got %v; want %v", got, want)
	}
	for name, size := range want {
		if got[name] != size {
			t.Fatalf("unexpected size for %q: got %d; want %d", name, got[name], size)
		}
	}
}

type testObjectFS struct {
	objectstorage.FS

	mu       sync.Mutex
	failPath string
	writes   []string
}

func newTestObjectFS(t testing.TB) *testObjectFS {
	t.Helper()
	fs := objectstorage.New(t.TempDir(), objectstorage.Options{
		Destination: "fs://" + t.TempDir(),
	})
	t.Cleanup(fs.MustClose)
	return &testObjectFS{FS: fs}
}

func (fs *testObjectFS) mustSetFile(t testing.TB, p string, data []byte) {
	t.Helper()
	if err := fs.FS.WriteFile(p, bytes.NewReader(data)); err != nil {
		t.Fatalf("cannot write %q: %s", p, err)
	}
}

func (fs *testObjectFS) WriteFile(p string, r io.ReadSeeker) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.failPath != "" && filepath.Clean(p) == filepath.Clean(fs.failPath) {
		fs.failPath = ""
		return errors.New("injected WriteFile failure")
	}
	fs.writes = append(fs.writes, filepath.ToSlash(filepath.Clean(p)))
	return fs.FS.WriteFile(p, r)
}

func newTestStorageForOffload(t *testing.T, objFS objectstorage.FS, rowsCount int) (*Storage, *partitionWrapper) {
	t.Helper()

	s := MustOpenStorage(t.TempDir(), &StorageConfig{Retention: 7 * 24 * time.Hour})
	t.Cleanup(s.MustClose)

	lr := newTestLogRows(1, rowsCount, 0)
	day := time.Now().UnixNano()/nsecsPerDay - 3
	for i := range lr.timestamps {
		lr.timestamps[i] = day*nsecsPerDay + int64(i)*int64(time.Second)
	}
	s.MustAddRows(lr)
	s.DebugFlush()
	s.objFS = objFS

	ptw := getTestPartition(s, day)
	if ptw == nil {
		t.Fatalf("cannot find partition for day %d", day)
	}
	ptw.incRef()
	return s, ptw
}

func getTestPartition(s *Storage, day int64) *partitionWrapper {
	s.partitionsLock.Lock()
	defer s.partitionsLock.Unlock()
	for _, ptw := range s.partitions {
		if ptw.day == day {
			return ptw
		}
	}
	return nil
}

func TestOffloadPartitionRetryAfterFailure(t *testing.T) {
	const rowsCount = 50

	for _, failFile := range []string{
		filepath.Join(datadbDirname, partsFilename),
		filepath.Join(indexdbDirname, partsFilename),
	} {
		t.Run(failFile, func(t *testing.T) {
			objFS := newTestObjectFS(t)
			s, ptw := newTestStorageForOffload(t, objFS, rowsCount)
			defer ptw.decRef()

			partitionPath := path.Join(partitionsDirname, ptw.pt.name)
			objFS.failPath = filepath.Join(partitionPath, failFile)
			if err := s.offloadPartition(ptw); err == nil {
				t.Fatalf("expecting the first offload attempt to fail")
			}
			if ok, _ := isRemotePartitionOffloaded(objFS, partitionPath); ok {
				t.Fatalf("the partition must not be marked as offloaded after the failed attempt")
			}
			if rptw := getTestPartition(s, ptw.day); rptw == nil || rptw.pt.isRemote {
				t.Fatalf("expecting the local partition to stay in place")
			}

			if err := s.offloadPartition(ptw); err != nil {
				t.Fatalf("unexpected error on the second offload attempt: %s", err)
			}

			rptw := getTestPartition(s, ptw.day)
			if rptw == nil || !rptw.pt.isRemote {
				t.Fatalf("expecting the partition to be replaced with the remote one")
			}
			if got := getRemoteRowsCount(rptw.pt); got != rowsCount {
				t.Fatalf("unexpected rows count in the offloaded partition; got %d; want %d", got, rowsCount)
			}
		})
	}
}

func TestGetMissingRemoteParts(t *testing.T) {
	files := map[string]uint64{
		"p1/metadata.json": 1,
		"p1/index.bin":     1,
		"p2/index.bin":     1,
		"p3/metadata.json": 1,
	}
	got := getMissingRemoteParts(files, []string{"p1", "p2", "p3", "p4"})
	if len(got) != 2 || got[0] != "p2" || got[1] != "p4" {
		t.Fatalf("unexpected missing parts; got %q; want [p2 p4]", got)
	}
	if got := getMissingRemoteParts(files, []string{"p1", "p3"}); len(got) != 0 {
		t.Fatalf("unexpected missing parts: %q", got)
	}
}

func TestLoadRemotePartitionsExpectedLocal(t *testing.T) {
	objFS, _ := buildRemotePartitionSnapshot(t, 10)

	t.Run("panics", func(t *testing.T) {
		s := newTestStorageForRemote(t, objFS)
		s.offload = 48 * time.Hour

		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expecting panic for a remote partition within -offload.period")
			}
		}()
		s.mustLoadRemotePartitions(func(int64) bool { return false })
	})

	t.Run("local copy exists inside offload period", func(t *testing.T) {
		s := newTestStorageForRemote(t, objFS)
		s.offload = 48 * time.Hour

		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expecting panic for a partition found both locally and remotely inside -offload.period")
			}
		}()
		s.mustLoadRemotePartitions(func(int64) bool { return true })
	})

	t.Run("local copy exists without offload", func(t *testing.T) {
		s := newTestStorageForRemote(t, objFS)

		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expecting panic for a partition found both locally and remotely without -offload.period")
			}
		}()
		s.mustLoadRemotePartitions(func(int64) bool { return true })
	})
}

func TestLoadRemotePartitionsLocalCopyOutsideOffloadPeriod(t *testing.T) {
	day := time.Now().UnixNano()/nsecsPerDay - 3
	partitionPath := filepath.Join(partitionsDirname, getPartitionNameFromDay(day))

	t.Run("complete remote", func(t *testing.T) {
		objFS := newTestObjectFS(t)
		objFS.mustSetFile(t, getRemotePartitionMarkerFile(partitionPath), []byte("[]"))
		s := newTestStorageForRemote(t, objFS)
		s.offload = 24 * time.Hour

		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("expecting panic for a partition found both locally and remotely")
			}
		}()
		s.mustLoadRemotePartitions(func(int64) bool { return true })
	})

	t.Run("incomplete remote", func(t *testing.T) {
		objFS := newTestObjectFS(t)
		objFS.mustSetFile(t, filepath.Join(partitionPath, datadbDirname, "p1", "index.bin"), []byte("x"))
		s := newTestStorageForRemote(t, objFS)
		s.offload = 24 * time.Hour

		for _, ptw := range s.mustLoadRemotePartitions(func(int64) bool { return true }) {
			if ptw != nil {
				t.Fatalf("unexpected remote partition loaded when the remote copy has no parts.json")
			}
		}
	})
}

func TestMustRemoveInterruptedLocalPartitions(t *testing.T) {
	storagePath := t.TempDir()
	objFS := newTestObjectFS(t)
	s := newTestStorageForRemote(t, objFS)

	f := func(name string, localPartsFile, remoteMarker bool) {
		t.Helper()

		partitionPath := filepath.Join(partitionsDirname, name)
		localPath := filepath.Join(storagePath, partitionPath)
		mustWriteTestFile(t, filepath.Join(localPath, "indexdb", "i1.bin"), "x")
		if localPartsFile {
			mustWriteTestFile(t, filepath.Join(localPath, datadbDirname, partsFilename), "[]")
		}
		if remoteMarker {
			objFS.mustSetFile(t, getRemotePartitionMarkerFile(partitionPath), []byte("[]"))
		} else {
			objFS.mustSetFile(t, filepath.Join(partitionPath, indexdbDirname, "i1.bin"), []byte("x"))
		}
	}
	f("20260101", false, true)
	f("20260102", true, true)
	f("20260103", false, false)

	s.mustRemoveInterruptedLocalPartitions(storagePath)

	for name, wantExist := range map[string]bool{"20260101": false, "20260102": true, "20260103": true} {
		_, err := os.Stat(filepath.Join(storagePath, partitionsDirname, name))
		if got := err == nil; got != wantExist {
			t.Fatalf("unexpected existence of the local partition %s; got %v; want %v", name, got, wantExist)
		}
	}
}

func TestOffloadPartitionRejectsWritesToReadOnlyHotPartition(t *testing.T) {
	const rowsCount = 50

	objFS := newTestObjectFS(t)
	s, ptw := newTestStorageForOffload(t, objFS, rowsCount)
	defer ptw.decRef()

	s.partitionsLock.Lock()
	isHot := s.ptwHot == ptw
	s.partitionsLock.Unlock()
	if !isHot {
		t.Fatalf("expecting the partition to be hot before offloading")
	}

	partitionPath := path.Join(partitionsDirname, ptw.pt.name)
	objFS.failPath = filepath.Join(partitionPath, datadbDirname, partsFilename)
	if err := s.offloadPartition(ptw); err == nil {
		t.Fatalf("expecting the offload attempt to fail")
	}

	s.partitionsLock.Lock()
	isHot = s.ptwHot == ptw
	s.partitionsLock.Unlock()
	if isHot {
		t.Fatalf("read-only partition must not stay hot")
	}

	lr := newTestLogRows(1, 1, 0)
	for i := range lr.timestamps {
		lr.timestamps[i] = ptw.day*nsecsPerDay + int64(i)*int64(time.Second)
	}
	s.MustAddRows(lr)
	s.DebugFlush()

	var ps PartitionStats
	ptw.pt.updateStats(&ps)
	if got := ps.RowsCount(); got != rowsCount {
		t.Fatalf("rows were added to the read-only partition; got %d rows; want %d", got, rowsCount)
	}
}

func mustWriteTestFile(t testing.TB, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("cannot create dir for %q: %s", path, err)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatalf("cannot write %q: %s", path, err)
	}
}

func TestOffloadPartitionSkipsPartsInMerge(t *testing.T) {
	objFS := newTestObjectFS(t)
	s, ptw := newTestStorageForOffload(t, objFS, 50)
	defer ptw.decRef()

	ddb := ptw.pt.ddb
	ddb.mustFlushInmemoryPartsToFiles(true)
	ddb.partsLock.Lock()
	pws := appendAllPartsForMergeLocked(nil, ddb.smallParts)
	ddb.partsLock.Unlock()
	if len(pws) == 0 {
		t.Fatalf("expecting at least one file part")
	}

	if err := s.offloadPartition(ptw); err == nil {
		t.Fatalf("expecting the offload to be skipped while parts are being merged")
	}
	if rptw := getTestPartition(s, ptw.day); rptw == nil || rptw.pt.isRemote {
		t.Fatalf("expecting the local partition to stay in place")
	}

	ddb.partsLock.Lock()
	for _, pw := range pws {
		pw.isInMerge = false
	}
	ddb.partsLock.Unlock()
	if err := s.offloadPartition(ptw); err != nil {
		t.Fatalf("unexpected error after merges are finished: %s", err)
	}
}

func TestUploadFileReaderStop(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "upload")
	if err != nil {
		t.Fatalf("cannot create file: %s", err)
	}
	defer f.Close()
	if _, err := f.WriteString("data"); err != nil {
		t.Fatalf("cannot write file: %s", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("cannot seek: %s", err)
	}

	stopCh := make(chan struct{})
	r := &uploadFileReader{f: f, stopCh: stopCh}
	buf := make([]byte, 2)
	if _, err := r.Read(buf); err != nil {
		t.Fatalf("unexpected error before stop: %s", err)
	}
	close(stopCh)
	if _, err := r.Read(buf); err != nil {
		t.Fatalf("expecting the grace period after stop; got %s", err)
	}
	r.stoppedAt = time.Now().Add(-time.Minute)
	if _, err := r.Read(buf); err != errForciblyStopped {
		t.Fatalf("expecting errForciblyStopped after the grace period; got %v", err)
	}
}

func TestMustClosePartitionRemoteNotOpened(t *testing.T) {
	objFS, partitionPath := buildRemotePartitionSnapshot(t, 50)

	s := newTestStorageForRemote(t, objFS)
	pt, ok := mustOpenRemotePartition(s, partitionPath, true)
	if !ok {
		t.Fatalf("the partition must be opened")
	}

	var ps PartitionStats
	pt.updateStats(&ps)
	if ps.DatadbStats.RemoteSizeBytes == 0 || ps.IndexdbStats.RemoteSizeBytes == 0 {
		t.Fatalf("remote sizes must be available before the partition is opened; got data=%d, indexdb=%d", ps.DatadbStats.RemoteSizeBytes, ps.IndexdbStats.RemoteSizeBytes)
	}
	if pt.isOpened.Load() {
		t.Fatalf("the partition must not be opened")
	}

	mustClosePartition(pt)
}
