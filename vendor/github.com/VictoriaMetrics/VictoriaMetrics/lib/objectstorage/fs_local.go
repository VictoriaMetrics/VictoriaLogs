package objectstorage

import (
	"io"
	"os"
	"path"
	"path/filepath"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// localFS implements FS on top of a local directory.
type localFS struct {
	dir string
}

func newLocalFS(dir string) *localFS {
	dir = filepath.Clean(dir)
	return &localFS{
		dir: dir,
	}
}

func (lfs *localFS) WriteFile(path string, r io.Reader) error {
	filePath := lfs.getLocalPath(path)
	dirPath := filepath.Dir(filePath)
	fs.MustMkdirIfNotExist(dirPath)

	// Do not use fs.MustWriteAtomic because it accepts []byte instead of io.Reader.
	// Using io.Reader(*os.File) allows copy_file_range to perform fast file-to-file copying.
	tmpPath := filePath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		logger.Panicf("FATAL: cannot create file: %s", err)
	}
	if _, err := io.Copy(f, r); err != nil {
		logger.Panicf("FATAL: cannot write file: %s", err)
	}
	if err := f.Sync(); err != nil {
		logger.Panicf("FATAL: cannot sync file: %s", err)
	}
	fs.MustClose(f)
	if err := os.Rename(tmpPath, filePath); err != nil {
		logger.Panicf("FATAL: cannot rename file: %s", err)
	}
	fs.MustSyncPath(dirPath)
	return nil
}

func (lfs *localFS) ReadFile(path string) ([]byte, error) {
	filePath := lfs.getLocalPath(path)
	data, err := os.ReadFile(filePath)
	if err != nil {
		logger.Panicf("FATAL: cannot read file: %s", err)
	}
	return data, nil
}

func (lfs *localFS) ReadRange(path string, buf []byte, offset int64) (int, error) {
	filePath := lfs.getLocalPath(path)
	r := fs.MustOpenReaderAt(filePath)
	r.MustReadAt(buf, offset)
	r.MustClose()
	return len(buf), nil
}

func (lfs *localFS) DeleteFiles(paths []string) error {
	for _, path := range paths {
		filePath := lfs.getLocalPath(path)
		if fs.IsPathExist(filePath) {
			fs.MustRemovePath(filePath)
		}
	}
	return nil
}

func (lfs *localFS) DeletePrefix(path string) error {
	dirPath := lfs.getLocalPath(path)
	fs.MustRemoveDir(dirPath)
	return nil
}

func (lfs *localFS) IsFileExist(path string) (bool, error) {
	filePath := lfs.getLocalPath(path)
	return fs.IsPathExist(filePath), nil
}

func (lfs *localFS) ListFilesRecursive(path string) (map[string]uint64, error) {
	dirPath := lfs.getLocalPath(path)
	files := make(map[string]uint64)
	if fs.IsPathExist(dirPath) {
		mustListFilesRecursive(dirPath, "", files)
	}
	return files, nil
}

func mustListFilesRecursive(dirPath, prefix string, files map[string]uint64) {
	des := fs.MustReadDir(dirPath)
	for _, de := range des {
		name := path.Join(prefix, de.Name())
		entryPath := filepath.Join(dirPath, de.Name())
		if de.IsDir() {
			mustListFilesRecursive(entryPath, name, files)
			continue
		}
		files[name] = fs.MustFileSize(entryPath)
	}
}

func (lfs *localFS) ListDirs(path string) ([]string, error) {
	dirPath := lfs.getLocalPath(path)
	if !fs.IsPathExist(dirPath) {
		return nil, nil
	}
	var dirs []string
	des := fs.MustReadDir(dirPath)
	for _, de := range des {
		if de.IsDir() {
			dirs = append(dirs, de.Name())
		}
	}
	return dirs, nil
}

func (lfs *localFS) GetPath(path string) string {
	return "file://" + lfs.getLocalPath(path)
}

func (lfs *localFS) MustClose() {}

// getLocalPath returns the local path for path relative to the storage root.
func (lfs *localFS) getLocalPath(path string) string {
	return filepath.Join(lfs.dir, path)
}
