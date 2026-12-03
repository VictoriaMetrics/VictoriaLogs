package tail

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/timeutil"
	"github.com/VictoriaMetrics/metrics"
)

// Commit tells the Tailer which read position can be stored in the checkpointsDB after Processor.TryAddLine call.
type Commit uint8

const (
	// CommitNone means that the line is accumulated together with the previous uncommitted lines,
	// so the previously committed position must be kept.
	CommitNone Commit = iota

	// CommitBeforeLine means that all the lines before the given line are processed,
	// while the given line itself is accumulated.
	//
	// This is useful for multi-line log entries, which end only when the first line of the next entry is read.
	CommitBeforeLine

	// CommitLine means that the given line and all the lines before it are processed.
	CommitLine
)

// Processor processes log lines from a single file.
// Log lines can be accumulated within a single file without committing them to the checkpointsDB.
type Processor interface {
	// TryAddLine processes a log line and returns the read position, which can be committed to the checkpointsDB.
	//
	// This allows accumulating multiple lines within a file before committing, which is useful for:
	// - Multi-line log entries that span across lines.
	// - Batching multiple log lines for efficiency.
	// - Custom log parsing that needs context from multiple lines.
	//
	// Note: when a log file is rotated, no checkpoint will be written until TryAddLine returns CommitBeforeLine or CommitLine
	// or until Flush returns true, ensuring log entries spanning multiple files are handled correctly.
	TryAddLine(line []byte) Commit

	// Flush flushes any internally accumulated state.
	// The caller is responsible for invoking Flush when no new log lines are expected for a while,
	// ensuring the accumulated state is propagated without waiting for the next line.
	//
	// force is false when the file has no new lines at the moment, so the Processor may keep the lines,
	// which are likely to be continued soon, such as the last lines of a multi-line log entry.
	// force is true when no more lines are going to be read from the file, since it is rotated or deleted.
	//
	// Flush returns true if all the lines passed to TryAddLine are processed,
	// so the current read position can be committed to the checkpointsDB.
	Flush(force bool) bool

	// MustClose releases all resources associated with the Processor and ensures proper cleanup of internal states.
	// It must be called after the target log file is deleted or vlagent is shutting down.
	//
	// MustClose may drop the lines, which aren't committed to the checkpointsDB yet,
	// since they are read again after vlagent restart. Call Flush before MustClose in order to process them.
	MustClose()
}

type Tailer struct {
	logFiles     map[string]struct{}
	logFilesLock sync.Mutex

	checkpointsDB *checkpointsDB

	wg     sync.WaitGroup
	stopCh chan struct{}
}

// Start initializes a new Tailer with the given checkpoints storage path.
// The caller must call Stop() when the Tailer is no longer needed.
//
// The Tailer maintains a checkpoint file as persistent state,
// allowing log reading to resume from the last position after vlagent restart.
func Start(checkpointsPath string) *Tailer {
	checkpointsDB, err := startCheckpointsDB(checkpointsPath)
	if err != nil {
		logger.Panicf("FATAL: cannot start checkpoints DB: %s", err)
	}

	return &Tailer{
		logFiles:      make(map[string]struct{}),
		checkpointsDB: checkpointsDB,
		stopCh:        make(chan struct{}),
	}
}

func (fc *Tailer) StartRead(relPath string, proc Processor) {
	// Use absolute paths to prevent duplicate logs in case the vlagent working directory changes.
	absPath, err := filepath.Abs(relPath)
	if err != nil {
		logger.Panicf("FATAL: cannot get absolute path of %q: %s", relPath, err)
	}

	fc.logFilesLock.Lock()
	_, ok := fc.logFiles[absPath]
	fc.logFiles[absPath] = struct{}{}
	fc.logFilesLock.Unlock()
	if ok {
		// Already reading from the file.
		proc.MustClose()
		return
	}

	fc.wg.Go(func() {
		lf := fc.openLogFile(absPath)
		fc.process(lf, proc)
	})
}

func (fc *Tailer) openLogFile(filePath string) *logFile {
	cp, ok := fc.checkpointsDB.get(filePath)
	if !ok {
		// No checkpoint found - start reading from the beginning of the file.
		return newLogFile(filePath)
	}

	lf, ok := tryResumeFromCheckpoint(filePath, cp)
	if !ok {
		fc.checkpointsDB.delete(filePath)
		return newLogFile(filePath)
	}
	return lf
}

func tryResumeFromCheckpoint(filePath string, cp checkpoint) (*logFile, bool) {
	// Do not ignore permission denied errors for files that vlagent processed before.
	const ignorePermissionErr = false
	f, inode, ok := openFileWithInode(cp.Path, ignorePermissionErr)
	if !ok {
		// The file was deleted just after StartRead was called.
		logger.Warnf("log file %q was deleted before being fully read; "+
			"this is expected if the file was deleted while vlagent was starting", filePath)
		return nil, false
	}

	if inode != cp.Inode {
		// Saved inode does not equal the actual inode. It usually means
		// vlagent was down when logrotate rotated the log file. Typically,
		// the last rotated file is located in the same directory uncompressed
		// with the same inode. Find it and continue reading to avoid log loss.
		// See also how kubelet manages log rotation:
		// https://github.com/kubernetes/kubernetes/blob/f794aa12d78f5b1f9579ce8a991a116a99a2c43c/pkg/kubelet/logs/container_log_manager.go#L414-L416

		_ = f.Close()

		renamedFile, ok := findRenamedFile(cp.Path, cp.Inode)
		if !ok {
			// Could not find the rotated file with matching inode.
			// This means the file was rotated and potentially removed before we could process it.
			logger.Warnf("skipping log file %q: rotated log file not found (inode=%d); "+
				"some log lines may have been lost; "+
				"this typically happens when logs rotate faster than vlagent can process them during startup or downtime; "+
				"consider increasing kubelet's --container-log-max-size to reduce log rotation frequency",
				filePath, cp.Inode)
			return nil, false
		}
		f = renamedFile
	}

	fp := getFileFingerprint(f)
	if fp == 0 || cp.Fingerprint != 0 && cp.Fingerprint != fp {
		logger.Warnf("skipping log file %q: file content changed unexpectedly (expected fingerprint=%d, got=%d); "+
			"log file was likely rotated and truncated before vlagent could finish reading; "+
			"some log lines may have been lost; "+
			"this typically happens when logs rotate faster than vlagent can process them during startup or downtime; "+
			"consider reducing log rotation frequency",
			filePath, cp.Fingerprint, fp)
		_ = f.Close()
		return nil, false
	}

	logfile, err := newLogFileFromFile(f, fp, cp.Path)
	if err != nil {
		logger.Panicf("FATAL: cannot create log file: %s", err)
	}
	logfile.setOffset(cp.Offset)

	return logfile, true
}

// getFileFingerprint returns a fingerprint of the file.
// This function returns 0 if the file does not contain any valid log lines.
func getFileFingerprint(f *os.File) uint64 {
	buf := make([]byte, maxFingerprintDataLen)
	n, err := f.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		logger.Panicf("FATAL: cannot read file %q: %s", f.Name(), err)
	}

	nl := bytes.IndexByte(buf[:n], '\n')
	if nl < 0 && n < len(buf) {
		// Line is not yet fully written - cannot calculate fingerprint.
		return 0
	}
	if nl >= 0 {
		buf = buf[:nl]
	}

	fp := calcFingerprint(buf)
	return fp
}

func (fc *Tailer) process(lf *logFile, proc Processor) {
	defer lf.close()
	defer proc.MustClose()

	bt := timeutil.NewBackoffTimer(200*time.Millisecond, 2*time.Second)

	for {
		if needStop(fc.stopCh) {
			// Do not flush the lines accumulated by proc, since they aren't committed to the checkpointsDB yet,
			// so they are read again after the restart. Flushing them may split a multi-line log entry,
			// which is still being written to the file, into two log entries.
			return
		}

		ok := lf.readLines(fc.stopCh, proc)
		if ok {
			// Some lines were read - update checkpoint and wait before checking again.
			fc.checkpointsDB.set(lf.checkpoint())
			bt.Reset()
			bt.Wait(fc.stopCh)
			continue
		}

		// No lines read - check the log file status.
		switch lf.status() {
		case logFileStatusNotRotated:
			// No more lines to read and file hasn't rotated - wait before checking again.
			fc.flushAndCommit(lf, proc, false)
			bt.Wait(fc.stopCh)
			continue
		case logFileStatusRotated:
			// Ensure all remaining lines are flushed to the rotated file and read from it.
			// Do not use fc.stopCh here to finish reading from the rotated file even if vlagent is shutting down.
			var neverStopCh chan struct{}
			bt.Reset()
			bt.Wait(neverStopCh)
			if lf.readLines(neverStopCh, proc) {
				// Double-check: if there are still new lines, it's an unexpected situation.
				bt.Wait(neverStopCh)
				if lf.readLines(neverStopCh, proc) {
					logger.Panicf("BUG: log file %q was appended after rotation", lf.path)
				}
			}

			if lf.tail != nil {
				rowsDroppedIncompleteLine.Inc()
				logger.Warnf("dropping incomplete log line %q from file %q during handling rotation "+
					"because it does not end with a newline", lf.tail.B, lf.path)
				lf.dropTail()
			}

			// Flush the lines accumulated from the rotated file before switching to the new file.
			fc.flushAndCommit(lf, proc, true)

			if lf.tryReopen() {
				fc.checkpointsDB.set(lf.checkpoint())
			} else {
				// Cannot reopen the file right now - wait before retrying.
				bt.Wait(fc.stopCh)
			}
			continue
		case logFileStatusDeleted:
			fc.forgetFile(lf.path)

			if lf.tail != nil {
				rowsDroppedIncompleteLine.Inc()
				logger.Warnf("dropping incomplete log line %q from file %q "+
					"because it does not end with a newline", lf.tail.B, lf.path)
				lf.dropTail()
			}

			// The file won't be read again, so flush the lines accumulated by proc.
			proc.Flush(true)
			return
		default:
			logger.Panicf("BUG: unexpected log file status")
		}
	}
}

// flushAndCommit flushes the lines accumulated by proc and commits the current read position
// to the checkpointsDB if proc has processed all the lines read from lf.
func (fc *Tailer) flushAndCommit(lf *logFile, proc Processor, force bool) {
	if proc.Flush(force) && lf.commitReadLines() {
		fc.checkpointsDB.set(lf.checkpoint())
	}
}

// forgetFile removes the given file from the tracking list and deletes its checkpoint.
// It is called when the file is not expected to reappear, so its state no longer needs to be stored.
func (fc *Tailer) forgetFile(filePath string) {
	fc.checkpointsDB.delete(filePath)

	fc.logFilesLock.Lock()
	defer fc.logFilesLock.Unlock()
	delete(fc.logFiles, filePath)
}

// findRenamedFile looks for a file with the given inode in the same directory as logPath.
func findRenamedFile(logPath string, inode uint64) (*os.File, bool) {
	actualPath := tryResolveSymlink(logPath)

	dir := path.Dir(actualPath)
	des, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false
		}
		logger.Panicf("FATAL: cannot read dir %q: %s", dir, err)
	}

	for _, de := range des {
		if de.IsDir() {
			continue
		}

		fileName := de.Name()
		if strings.HasSuffix(fileName, ".gz") {
			continue
		}

		filePath := path.Join(dir, fileName)
		// Ignore permission denied errors when trying to find renamed
		// file, since dir may contain non-log files.
		// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1796
		const ignorePermissionErr = true
		file, fileInode, ok := openFileWithInode(filePath, ignorePermissionErr)
		if !ok {
			continue
		}

		if fileInode == inode {
			return file, true
		}

		_ = file.Close()
	}

	return nil, false
}

// CleanupCheckpoints removes all checkpoints for files that are no longer being processed.
func (fc *Tailer) CleanupCheckpoints() {
	unusedCheckpoints := fc.getUnusedCheckpoints()
	if len(unusedCheckpoints) == 0 {
		return
	}

	for _, cp := range unusedCheckpoints {
		fc.checkpointsDB.delete(cp.Path)
	}

	logger.Warnf("%d log files were deleted before being fully read; "+
		"this is expected if files were deleted while vlagent was restarting; "+
		"an example of such file: %q", len(unusedCheckpoints), unusedCheckpoints[0].Path)
}

func (fc *Tailer) getUnusedCheckpoints() []checkpoint {
	cps := fc.checkpointsDB.getAll()

	fc.logFilesLock.Lock()
	defer fc.logFilesLock.Unlock()

	var unused []checkpoint
	for _, cp := range cps {
		if _, ok := fc.logFiles[cp.Path]; ok {
			continue
		}
		unused = append(unused, cp)
	}
	return unused
}

func (fc *Tailer) IsTailing(relPath string) bool {
	// Use absolute paths to prevent duplicate logs in case the vlagent working directory changes.
	absPath, err := filepath.Abs(relPath)
	if err != nil {
		logger.Panicf("FATAL: cannot get absolute path of %q: %s", relPath, err)
	}

	fc.logFilesLock.Lock()
	defer fc.logFilesLock.Unlock()

	_, ok := fc.logFiles[absPath]
	return ok
}

func (fc *Tailer) Stop() {
	close(fc.stopCh)
	fc.wg.Wait()
	fc.checkpointsDB.stop()
}

func needStop(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// openFileWithInode returns a file and its inode for the given path. If the file does not exist, it returns false instead.
//
// When ignorePermissionErr is true, a permission denied error is treated as if the file does not exist.
func openFileWithInode(p string, ignorePermissionErr bool) (*os.File, uint64, bool) {
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, false
		}
		if ignorePermissionErr && errors.Is(err, os.ErrPermission) {
			return nil, 0, false
		}
		logger.Panicf("FATAL: cannot open file: %s", err)
	}

	fi, err := f.Stat()
	if err != nil {
		logger.Panicf("FATAL: cannot stat file: %s", err)
	}
	inode := getInode(fi)

	return f, inode, true
}

// tryResolveSymlink resolves symlink to its target path.
//
// Relative symlink targets are resolved against the directory containing the symlink.
// If symlink cannot be resolved (e.g., symlink is not valid), returns the original path.
func tryResolveSymlink(symlink string) string {
	resolvedPath, err := filepath.EvalSymlinks(symlink)
	if err != nil {
		return symlink
	}
	return resolvedPath
}

var tooLongLinesSkipped = metrics.GetOrCreateCounter("vl_too_long_lines_skipped_total")
var rowsDroppedIncompleteLine = metrics.GetOrCreateCounter(`vl_rows_dropped_total{reason="incomplete_line"}`)
