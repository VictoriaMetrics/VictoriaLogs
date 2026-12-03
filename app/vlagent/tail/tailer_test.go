package tail

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTailer(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, inode := createTestLogFile(t)

	f := func(resultExpected string, linesExpected int, inodeExpected uint64, offsetExpected int) {
		t.Helper()

		tailer := Start(checkpointsPath)

		proc := newTestProcessor(nil)
		proc.expect(linesExpected)
		tailer.StartRead(logFilePath, proc)
		proc.wait()

		tailer.Stop()

		if err := proc.verify(resultExpected); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		cpGot, ok := tailer.checkpointsDB.get(logFilePath)
		if !ok {
			t.Fatalf("checkpoint for %q is missing", logFilePath)
		}

		if cpGot.Inode != inodeExpected {
			t.Fatalf("unexpected inode in checkpoint; got %d; want %d", cpGot.Inode, inodeExpected)
		}
		if cpGot.Offset != int64(offsetExpected) {
			t.Fatalf("unexpected offset in checkpoint; got %d; want %d", cpGot.Offset, offsetExpected)
		}
	}

	// Test that the tailer reads all log lines from the given log file.
	writeLinesToFile(t, logFilePath, "line1", "line2", "line3", "line4", "line5")
	resultExpected := "line1\nline2\nline3\nline4\nline5\n"
	linesExpected := 5
	offsetExpected := len(resultExpected)
	f(resultExpected, linesExpected, inode, offsetExpected)

	// Test that the tailer continues reading from the last read offset after restart.
	writeLinesToFile(t, logFilePath, "line6", "line7")
	resultExpected = "line6\nline7\n"
	linesExpected = 2
	offsetExpected += len(resultExpected)
	f(resultExpected, linesExpected, inode, offsetExpected)

	// Verify 'rename-create' rotation: the tailer should detect the new log file and successfully resume reading after a restart.
	writeLinesToFile(t, logFilePath, "1", "22")
	rotateRenameCreate(t, logFilePath)
	inode = updateInode(t, logFilePath, inode)

	writeLinesToFile(t, logFilePath, "333")
	resultExpected = "1\n22\n333\n"
	linesExpected = 3
	offsetExpected = len("333\n")
	f(resultExpected, linesExpected, inode, offsetExpected)

	// Verify 'copy-truncate' rotation: the tailer should detect the truncation and start reading the file from the beginning after a restart.
	writeLinesToFile(t, logFilePath, "foo", "bar")
	rotateCopyTruncate(t, logFilePath)
	writeLinesToFile(t, logFilePath, "baz")
	// It's expected that 'foo' and 'bar' are lost by vlagent due to truncation.
	resultExpected = "baz\n"
	linesExpected = 1
	offsetExpected = len("baz\n")
	f(resultExpected, linesExpected, inode, offsetExpected)

	// vlagent must not fail on permission denied
	// error for files while finding renamed log file.
	rotateRenameCreate(t, logFilePath)
	inode = updateInode(t, logFilePath, inode)
	writeLinesToFile(t, logFilePath, "foobar")
	logDirPath := filepath.Dir(tryResolveSymlink(logFilePath))
	createFile(t, filepath.Join(logDirPath, "_permission-denied.txt"), 000)
	resultExpected = "foobar\n"
	linesExpected = 1
	offsetExpected = len("foobar\n")
	f(resultExpected, linesExpected, inode, offsetExpected)

	// vlagent must not join incomplete log files split across multiple files.
	writeToFile(t, logFilePath, "foo\nbar")
	rotateRenameCreate(t, logFilePath)
	inode = updateInode(t, logFilePath, inode)
	writeToFile(t, logFilePath, "baz\n")
	resultExpected = "foo\nbaz\n"
	linesExpected = 2
	offsetExpected = len("baz\n")
	f(resultExpected, linesExpected, inode, offsetExpected)
}

func createFile(t *testing.T, path string, perm os.FileMode) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE, perm)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
}

// TestHandleRotationRenameCreate verifies that vlagent switches to the new log file by tracking inode changes.
func TestHandleRotationRenameCreate(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, _ := createTestLogFile(t)

	tailer := Start(checkpointsPath)
	defer tailer.Stop()

	proc := newTestProcessor(nil)
	tailer.StartRead(logFilePath, proc)

	for _, s := range []string{"foo", "bar", "baz"} {
		proc.expect(1)
		writeLinesToFile(t, logFilePath, s)
		proc.wait()
	}

	oldPath := rotateRenameCreate(t, logFilePath)

	// Simulate a scenario where the log file was rotated, but the old file was still appended to.
	for _, s := range []string{"1", "2", "3"} {
		proc.expect(1)
		writeLinesToFile(t, oldPath, s)
		proc.wait()
	}

	for _, s := range []string{"VictoriaMetrics", "VictoriaLogs", "VictoriaTraces"} {
		proc.expect(1)
		writeLinesToFile(t, logFilePath, s)
		proc.wait()
	}

	expected := `foo
bar
baz
1
2
3
VictoriaMetrics
VictoriaLogs
VictoriaTraces
`
	if err := proc.verify(expected); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
}

// TestHandleRotationCopyTruncate verifies that vlagent detects log truncation by tracking file size reduction.
func TestHandleRotationCopyTruncate(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, _ := createTestLogFile(t)

	tailer := Start(checkpointsPath)
	defer tailer.Stop()

	proc := newTestProcessor(nil)
	tailer.StartRead(logFilePath, proc)

	for _, s := range []string{"foo", "bar", "baz"} {
		proc.expect(1)
		writeLinesToFile(t, logFilePath, s)
		proc.wait()
	}

	rotateCopyTruncate(t, logFilePath)

	for _, s := range []string{"ping", "pong"} {
		proc.expect(1)
		writeLinesToFile(t, logFilePath, s)
		proc.wait()
	}

	expected := `foo
bar
baz
ping
pong
`
	if err := proc.verify(expected); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
}

func TestCommitPartialLines(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, inode := createTestLogFile(t)

	f := func(isFull []bool, readLinesExpected int, inodeExpected uint64, offsetExpected int) {
		t.Helper()

		i := 0
		commitFn := func(line []byte) bool {
			full := isFull[i]
			i++
			return full
		}

		tailer := Start(checkpointsPath)

		proc := newTestProcessor(commitFn)
		proc.expect(readLinesExpected)
		tailer.StartRead(logFilePath, proc)
		proc.wait()

		tailer.Stop()

		cpGot, ok := tailer.checkpointsDB.get(logFilePath)
		if !ok {
			t.Fatalf("checkpoint for %q is missing", logFilePath)
		}

		if cpGot.Inode != inodeExpected {
			t.Fatalf("unexpected inode in checkpoint; got %d; want %d", cpGot.Inode, inodeExpected)
		}
		if cpGot.Offset != int64(offsetExpected) {
			t.Fatalf("unexpected offset in checkpoint; got %d; want %d", cpGot.Offset, offsetExpected)
		}
	}

	// Verify that the tailer commits only the full line to the checkpointsDB.
	writeLinesToFile(t, logFilePath, "2025-10-16T15:37:36.1Z stderr F full line", "2025-10-16T15:37:36.1Z stderr P foo")
	isFull := []bool{true, false}
	readLinesExpected := 2
	offsetExpected := len("2025-10-16T15:37:36.1Z stderr F full line\n")
	f(isFull, readLinesExpected, inode, offsetExpected)

	// Write another partial line to the rotated log file to ensure that the tailer switches to the new file.
	rotateRenameCreate(t, logFilePath)
	newInode := updateInode(t, logFilePath, inode)
	writeLinesToFile(t, logFilePath, "2025-10-16T15:37:36.1Z stderr P bar")
	isFull = []bool{false, false}
	readLinesExpected = 2
	f(isFull, readLinesExpected, inode, offsetExpected)

	// Write a final line to the rotated log file and verify that the tailer commits the full line to the checkpointsDB.
	writeLinesToFile(t, logFilePath, "2025-10-16T15:37:36.1Z stderr F baz")
	readLinesExpected = 3
	isFull = []bool{false, false, true}
	offsetExpected = len("2025-10-16T15:37:36.1Z stderr P bar\n" + "2025-10-16T15:37:36.1Z stderr F baz\n")
	f(isFull, readLinesExpected, newInode, offsetExpected)
}

// TestCommitBeforeLine verifies that a pending multi-line log entry is read again from its first line after restart.
func TestCommitBeforeLine(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, inode := createTestLogFile(t)

	f := func(linesExpected int, entriesExpected []string, offsetExpected int) {
		t.Helper()

		tailer := Start(checkpointsPath)

		// Flush doesn't process the pending log entry in order to simulate vlagent crash while the log entry is pending.
		proc := newTestMultilineProcessor(false)
		proc.expect(linesExpected)
		tailer.StartRead(logFilePath, proc)
		proc.wait()

		tailer.Stop()

		proc.verifyEntries(t, entriesExpected)
		verifyCheckpoint(t, tailer, logFilePath, inode, offsetExpected)
	}

	// The last log entry is pending, so it isn't committed.
	writeToFile(t, logFilePath, "A1\n a2\nB1\n b2\n")
	f(4, []string{"A1\n a2"}, len("A1\n a2\n"))

	// The pending log entry is read again from its first line after restart.
	writeToFile(t, logFilePath, " b3\nC1\n")
	f(4, []string{"B1\n b2\n b3"}, len("A1\n a2\nB1\n b2\n b3\n"))
}

// TestFlushCommitsReadLines verifies that the read position is committed after the pending log entry is flushed.
func TestFlushCommitsReadLines(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, inode := createTestLogFile(t)

	data := "A1\n a2\nB1\n b2\n"
	writeToFile(t, logFilePath, data)

	tailer := Start(checkpointsPath)
	proc := newTestMultilineProcessor(true)
	proc.expect(4)
	tailer.StartRead(logFilePath, proc)
	proc.wait()
	proc.waitFlush(t)
	tailer.Stop()

	proc.verifyEntries(t, []string{"A1\n a2", "B1\n b2"})
	verifyCheckpoint(t, tailer, logFilePath, inode, len(data))

	// The flushed log entries aren't read again after restart.
	tailer = Start(checkpointsPath)
	proc = newTestMultilineProcessor(true)
	tailer.StartRead(logFilePath, proc)
	proc.waitFlush(t)
	tailer.Stop()

	proc.verifyEntries(t, nil)
	verifyCheckpoint(t, tailer, logFilePath, inode, len(data))
}

// TestMultilineEntryRotation verifies that a pending multi-line log entry is completed from the rotated file
// and is flushed before switching to the new file.
func TestMultilineEntryRotation(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, inode := createTestLogFile(t)

	// Simulate vlagent crash while the log entry is pending.
	writeToFile(t, logFilePath, "A1\n a2\n")
	tailer := Start(checkpointsPath)
	proc := newTestMultilineProcessor(false)
	proc.expect(2)
	tailer.StartRead(logFilePath, proc)
	proc.wait()
	tailer.Stop()

	proc.verifyEntries(t, nil)
	verifyCheckpoint(t, tailer, logFilePath, inode, 0)

	// The log file is rotated while vlagent is down, and the application continues writing the log entry to the rotated file.
	oldPath := rotateRenameCreate(t, logFilePath)
	newInode := updateInode(t, logFilePath, inode)
	writeToFile(t, oldPath, " a3\n")
	writeToFile(t, logFilePath, "B1\n")

	tailer = Start(checkpointsPath)
	proc = newTestMultilineProcessor(true)
	proc.expect(4)
	tailer.StartRead(logFilePath, proc)
	proc.wait()
	proc.waitFlush(t)
	tailer.Stop()

	proc.verifyEntries(t, []string{"A1\n a2\n a3", "B1"})
	verifyCheckpoint(t, tailer, logFilePath, newInode, len("B1\n"))
}

// TestMultilineEntryFlushOnRotation verifies that a pending multi-line log entry is flushed before switching to the new file,
// even if the processor keeps it on idle Flush calls.
func TestMultilineEntryFlushOnRotation(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, inode := createTestLogFile(t)

	writeToFile(t, logFilePath, "A1\n a2\n")
	tailer := Start(checkpointsPath)
	proc := newTestMultilineProcessor(false)
	proc.expect(2)
	tailer.StartRead(logFilePath, proc)
	proc.wait()

	rotateRenameCreate(t, logFilePath)
	newInode := updateInode(t, logFilePath, inode)

	// The line at the start of the new file must not be appended to the log entry from the rotated file.
	proc.expect(1)
	writeToFile(t, logFilePath, " b1\n")
	proc.wait()
	tailer.Stop()

	proc.verifyEntries(t, []string{"A1\n a2"})
	verifyCheckpoint(t, tailer, logFilePath, newInode, 0)
}

// TestMultilineEntryFlushOnDelete verifies that a pending multi-line log entry is flushed when the file is deleted.
func TestMultilineEntryFlushOnDelete(t *testing.T) {
	checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
	logFilePath, _ := createTestLogFile(t)

	writeToFile(t, logFilePath, "A1\n a2\n")
	tailer := Start(checkpointsPath)
	proc := newTestMultilineProcessor(false)
	proc.expect(2)
	tailer.StartRead(logFilePath, proc)
	proc.wait()

	// logFilePath is a symlink, so remove both the target file and the symlink.
	target, err := os.Readlink(logFilePath)
	if err != nil {
		t.Fatalf("cannot read symlink %q: %s", logFilePath, err)
	}
	for _, path := range []string{target, logFilePath} {
		if err := os.Remove(path); err != nil {
			t.Fatalf("cannot remove %q: %s", path, err)
		}
	}
	proc.waitClose(t)
	tailer.Stop()

	proc.verifyEntries(t, []string{"A1\n a2"})
}

func verifyCheckpoint(t *testing.T, tailer *Tailer, logFilePath string, inodeExpected uint64, offsetExpected int) {
	t.Helper()

	cp, ok := tailer.checkpointsDB.get(logFilePath)
	if !ok {
		t.Fatalf("checkpoint for %q is missing", logFilePath)
	}
	if cp.Inode != inodeExpected {
		t.Fatalf("unexpected inode in checkpoint; got %d; want %d", cp.Inode, inodeExpected)
	}
	if cp.Offset != int64(offsetExpected) {
		t.Fatalf("unexpected offset in checkpoint; got %d; want %d", cp.Offset, offsetExpected)
	}
}

// TestRestoringFromFingerprint verifies that vlagent restores checkpoints
// for a file with the same inode based on its fingerprint.
func TestRestoringFromFingerprint(t *testing.T) {
	f := func(file1, file2 string, outExpected string) {
		t.Helper()

		checkpointsPath := filepath.Join(t.TempDir(), "checkpoints.json")
		logFilePath, _ := createTestLogFile(t)

		proc := newTestProcessor(nil)

		for _, s := range []string{file1, file2} {
			proc.expect(1)

			if err := os.Truncate(logFilePath, 0); err != nil {
				t.Fatalf("cannot truncate %q: %s", logFilePath, err)
			}
			writeToFile(t, logFilePath, s)

			tailer := Start(checkpointsPath)

			tailer.StartRead(logFilePath, proc)
			proc.wait()

			tailer.Stop()
		}

		if err := proc.verify(outExpected); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
	}

	// The same fingerprints.
	file1 := "2025-10-16T15:37:36.1Z stderr F foo\n"
	file2 := file1 + "2025-10-16T15:37:36.2Z stderr F bar\n"
	expected := file2
	f(file1, file2, expected)

	// The same fingerprints with empty lines.
	file1 = "\n"
	file2 = file1 + "\n"
	expected = file2
	f(file1, file2, expected)

	// Different fingerprints.
	file1 = "2025-10-16T15:37:36.3Z stderr F foo\n"
	file2 = "2025-10-16T15:37:36.4Z stderr F bar\n"
	expected = file1 + file2
	f(file1, file2, expected)

	// Different fingerprints with empty lines.
	file1 = "2025-10-16T15:37:36.5Z stderr F foo\n"
	file2 = "\n"
	expected = file1 + file2
	f(file1, file2, expected)

	// Content length more than maxFingerprintDataLen.
	file1 = "2025-10-16T15:37:36.6Z stderr F foo bar baz 01234567890123456789001234567890\n"
	file2 = "2025-10-16T15:37:36.7Z stderr F bar\n"
	expected = file1 + file2
	f(file1, file2, expected)

	// Content length exceeds maxLogLineSize.
	file1 = "2025-10-16T15:37:36.1Z stderr F " + strings.Repeat("a", maxLogLineSize) + "\n" +
		"2025-10-16T15:37:35.8Z stderr F foo\n"
	file2 = "2025-10-16T15:37:36.9Z stderr F bar\n"
	expected = `2025-10-16T15:37:35.8Z stderr F foo
2025-10-16T15:37:36.9Z stderr F bar
`
	f(file1, file2, expected)
}

type testProcessor struct {
	lines    []string
	commitFn func([]byte) bool
	wg       sync.WaitGroup
}

func newTestProcessor(commitFn func([]byte) bool) *testProcessor {
	return &testProcessor{
		commitFn: commitFn,
	}
}

func (p *testProcessor) expect(n int) {
	p.wg.Add(n)
}

func (p *testProcessor) TryAddLine(line []byte) Commit {
	defer p.wg.Done()
	p.lines = append(p.lines, string(line))
	if p.commitFn == nil || p.commitFn(line) {
		return CommitLine
	}
	return CommitNone
}

func (p *testProcessor) Flush(_ bool) bool {
	// Uncommitted lines are kept until the line, which completes them, is read.
	return p.commitFn == nil
}

func (p *testProcessor) MustClose() {}

func (p *testProcessor) wait() {
	p.wg.Wait()
}

func (p *testProcessor) verify(expected string) error {
	got := ""
	if len(p.lines) > 0 {
		got = strings.Join(p.lines, "\n") + "\n"
	}
	if got != expected {
		return fmt.Errorf("unexpected log lines;\ngot:\n%q\nwant:\n%q", got, expected)
	}
	return nil
}

// testMultilineProcessor joins lines starting with a space with the previous line into a single log entry.
type testMultilineProcessor struct {
	// flushPending defines whether Flush(false) processes the pending log entry.
	// Flush(true) always processes it.
	flushPending bool

	entries []string
	pending []string

	linesWG  sync.WaitGroup
	flushCh  chan struct{}
	closedCh chan struct{}
}

func newTestMultilineProcessor(flushPending bool) *testMultilineProcessor {
	return &testMultilineProcessor{
		flushPending: flushPending,
		flushCh:      make(chan struct{}, 1),
		closedCh:     make(chan struct{}),
	}
}

// waitClose waits for the MustClose call.
func (p *testMultilineProcessor) waitClose(t *testing.T) {
	t.Helper()

	select {
	case <-p.closedCh:
	case <-time.After(10 * time.Second):
		t.Fatalf("timeout while waiting for MustClose call")
	}
}

func (p *testMultilineProcessor) expect(n int) {
	p.linesWG.Add(n)
}

func (p *testMultilineProcessor) wait() {
	p.linesWG.Wait()
}

// waitFlush waits for the next Flush call.
func (p *testMultilineProcessor) waitFlush(t *testing.T) {
	t.Helper()

	select {
	case <-p.flushCh:
	default:
	}
	select {
	case <-p.flushCh:
	case <-time.After(10 * time.Second):
		t.Fatalf("timeout while waiting for Flush call")
	}
}

func (p *testMultilineProcessor) TryAddLine(line []byte) Commit {
	defer p.linesWG.Done()

	if len(p.pending) > 0 && strings.HasPrefix(string(line), " ") {
		p.pending = append(p.pending, string(line))
		return CommitNone
	}
	p.flush()
	p.pending = append(p.pending, string(line))
	return CommitBeforeLine
}

func (p *testMultilineProcessor) flush() {
	if len(p.pending) == 0 {
		return
	}
	p.entries = append(p.entries, strings.Join(p.pending, "\n"))
	p.pending = p.pending[:0]
}

func (p *testMultilineProcessor) Flush(force bool) bool {
	ok := p.flushPending || force
	if ok {
		p.flush()
	}
	select {
	case p.flushCh <- struct{}{}:
	default:
	}
	return ok
}

func (p *testMultilineProcessor) MustClose() {
	close(p.closedCh)
}

func (p *testMultilineProcessor) verifyEntries(t *testing.T, entriesExpected []string) {
	t.Helper()

	if !slices.Equal(p.entries, entriesExpected) {
		t.Fatalf("unexpected log entries;\ngot:\n%q\nwant:\n%q", p.entries, entriesExpected)
	}
}

// rotateRenameCreate rotates the currentFile using "rename-create" (aka "create" in logrotate) rotation method,
// and returns the new name of the rotated log file.
func rotateRenameCreate(t *testing.T, currentFile string) string {
	t.Helper()

	currentFile = tryResolveSymlink(currentFile)
	rotatedFile := fmt.Sprintf("%s-%d", currentFile, time.Now().UnixNano())

	if err := os.Rename(currentFile, rotatedFile); err != nil {
		t.Fatalf("failed to rename log file: %s", err)
	}
	f, err := os.Create(currentFile)
	if err != nil {
		t.Fatalf("failed to create new log file: %s", err)
	}
	defer f.Close()

	return rotatedFile
}

func rotateCopyTruncate(t *testing.T, currentFile string) {
	t.Helper()

	currentFile = tryResolveSymlink(currentFile)
	rotatedFile := fmt.Sprintf("%s-%d", currentFile, time.Now().UnixNano())

	current, err := os.Open(currentFile)
	if err != nil {
		t.Fatalf("failed to create new log file: %s", err)
	}
	defer current.Close()

	rotated, err := os.Create(rotatedFile)
	if err != nil {
		t.Fatalf("failed to create new log file: %s", err)
	}
	defer rotated.Close()

	if _, err := io.Copy(rotated, current); err != nil {
		t.Fatalf("failed to copy log file: %s", err)
	}

	if err := os.Truncate(currentFile, 0); err != nil {
		t.Fatalf("failed to truncate log file: %s", err)
	}
}

func updateInode(t *testing.T, filename string, oldInode uint64) uint64 {
	t.Helper()

	stat, ok := mustStat(filename)
	if !ok {
		t.Fatalf("file %q does not exist", filename)
	}
	inode := getInode(stat)
	if oldInode == inode {
		t.Fatalf("file %q already has inode %d", filename, inode)
	}
	return inode
}

func TestTryResolveSymlink(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("cannot resolve temp dir: %s", err)
	}
	physicalDir := filepath.Join(root, "physical")
	linksDir := filepath.Join(root, "links")
	for _, dir := range []string{physicalDir, linksDir} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatalf("cannot create dir: %s", err)
		}
	}
	target := filepath.Join(physicalDir, "app.log")
	createFile(t, target, 0o644)

	// relative symlink must be resolved against the directory of the symlink
	relLink := filepath.Join(linksDir, "app.log")
	if err := os.Symlink("../physical/app.log", relLink); err != nil {
		t.Fatalf("cannot create symlink: %s", err)
	}
	if got := tryResolveSymlink(relLink); got != target {
		t.Fatalf("unexpected path for relative symlink; got %q; want %q", got, target)
	}

	// non-existing path must be returned as is
	missing := filepath.Join(root, "missing.log")
	if got := tryResolveSymlink(missing); got != missing {
		t.Fatalf("unexpected path for missing file; got %q; want %q", got, missing)
	}
}
