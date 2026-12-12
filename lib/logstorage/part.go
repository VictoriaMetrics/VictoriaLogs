package logstorage

import (
	"bytes"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/cespare/xxhash/v2"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/filestream"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/objectstorage"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/prefixfilter"
)

type part struct {
	// pt is the partition the part belongs to
	pt *partition

	// path is the path to the part on disk.
	//
	// If the part is in-memory then the path is empty.
	path string

	// ph contains partHeader for the given part.
	ph partHeader

	// columnNameIDs is a mapping from column names seen in the given part to internal IDs.
	// The internal IDs are used in columnHeaderRef.
	columnNameIDs map[string]uint64

	// columnNames is a mapping from internal IDs to column names.
	// The internal IDs are used in columnHeaderRef.
	columnNames []string

	// columnIdxs is a mapping from column name to the corresponding item at bloomValuesShards
	columnIdxs map[string]uint64

	// indexBlockHeaders contains a list of indexBlockHeader entries for the given part.
	indexBlockHeaders []indexBlockHeader

	indexFile              fs.MustReadAtCloser
	columnsHeaderIndexFile fs.MustReadAtCloser
	columnsHeaderFile      fs.MustReadAtCloser
	timestampsFile         fs.MustReadAtCloser

	messageBloomValues bloomValuesReaderAt
	oldBloomValues     bloomValuesReaderAt

	bloomValuesShards []bloomValuesReaderAt

	prefetchFiles      []prefetchFile
	prefetchBloomFiles []prefetchFile
}

type bloomValuesReaderAt struct {
	bloom  fs.MustReadAtCloser
	values fs.MustReadAtCloser
}

func (r *bloomValuesReaderAt) appendClosers(dst []fs.MustCloser) []fs.MustCloser {
	dst = append(dst, r.bloom)
	dst = append(dst, r.values)
	return dst
}

func mustOpenInmemoryPart(pt *partition, mp *inmemoryPart) *part {
	var p part
	p.pt = pt
	p.path = ""
	p.ph = mp.ph

	// Read columnNames
	columnNamesReader := mp.columnNames.NewReader()
	p.columnNames, p.columnNameIDs = mustReadColumnNames(columnNamesReader)
	columnNamesReader.MustClose()

	// Read columnIdxs
	columnIdxsReader := mp.columnIdxs.NewReader()
	p.columnIdxs = mustReadColumnIdxs(columnIdxsReader, p.columnNames, p.ph.BloomValuesShardsCount)
	columnIdxsReader.MustClose()

	// Read metaindex
	metaindexReader := mp.metaindex.NewReader()
	var mrs readerWithStats
	mrs.init(metaindexReader)
	p.indexBlockHeaders = mustReadIndexBlockHeaders(p.indexBlockHeaders[:0], &mrs)
	metaindexReader.MustClose()

	// Open data files
	p.indexFile = &mp.index
	p.columnsHeaderIndexFile = &mp.columnsHeaderIndex
	p.columnsHeaderFile = &mp.columnsHeader
	p.timestampsFile = &mp.timestamps

	// Open files with bloom filters and column values
	p.messageBloomValues.bloom = &mp.messageBloomValues.bloom
	p.messageBloomValues.values = &mp.messageBloomValues.values

	p.bloomValuesShards = []bloomValuesReaderAt{
		{
			bloom:  &mp.fieldBloomValues.bloom,
			values: &mp.fieldBloomValues.values,
		},
	}

	return &p
}

func mustOpenRemotePart(pt *partition, allPartFiles map[string]uint64, dir, name string) *part {
	objFS := pt.s.objFS
	var p part
	p.pt = pt
	p.path = path.Join(dir, name)

	metadataOpenPath := path.Join(dir, name, metadataFilename)
	metadataLookupPath := path.Join(name, metadataFilename)
	if _, ok := allPartFiles[metadataLookupPath]; !ok {
		logger.Panicf("FATAL: cannot locate part header file %q", objFS.GetPath(metadataOpenPath))
	}

	mustGetOpenPath := func(p string) string {
		lookupPath := path.Join(name, p)
		openPath := path.Join(dir, name, p)
		if _, ok := allPartFiles[lookupPath]; !ok {
			logger.Panicf("FATAL: cannot locate part file %s", objFS.GetPath(openPath))
		}
		return openPath
	}
	getReader := func(p string) *objectstorage.ReaderAt {
		return objectstorage.NewReaderAt(objFS, mustGetOpenPath(p))
	}
	getSmallFileReader := func(p string) filestream.ReadCloser {
		openPath := mustGetOpenPath(p)
		data, err := objFS.ReadFile(openPath)
		if err != nil {
			logger.Panicf("FATAL: cannot read file %q: %s", objFS.GetPath(openPath), err)
		}
		return &bytesReadCloser{
			Reader: bytes.NewReader(data),
			path:   objFS.GetPath(openPath),
		}
	}

	metadata, err := objFS.ReadFile(metadataOpenPath)
	if err != nil {
		logger.Panicf("FATAL: cannot get header file %q: %s", objFS.GetPath(metadataOpenPath), err)
	}
	p.ph.mustUnmarshalMetadata(metadata, objFS.GetPath(metadataOpenPath))

	// Read columnNames
	if p.ph.FormatVersion >= 1 {
		columnNamesReader := getSmallFileReader(columnNamesFilename)
		p.columnNames, p.columnNameIDs = mustReadColumnNames(columnNamesReader)
		columnNamesReader.MustClose()
	}
	if p.ph.FormatVersion >= 3 {
		columnIdxsReader := getSmallFileReader(columnIdxsFilename)
		p.columnIdxs = mustReadColumnIdxs(columnIdxsReader, p.columnNames, p.ph.BloomValuesShardsCount)
		columnIdxsReader.MustClose()
	}

	// Read metaindex
	metaindexReader := getSmallFileReader(metaindexFilename)
	var mrs readerWithStats
	mrs.init(metaindexReader)
	p.indexBlockHeaders = mustReadIndexBlockHeaders(p.indexBlockHeaders[:0], &mrs)
	mrs.MustClose()

	// Open data files
	p.indexFile = getReader(indexFilename)
	if p.ph.FormatVersion >= 1 {
		p.columnsHeaderIndexFile = getReader(columnsHeaderIndexFilename)
	}
	p.columnsHeaderFile = getReader(columnsHeaderFilename)
	p.timestampsFile = getReader(timestampsFilename)

	// Open files with bloom filters and column values
	p.messageBloomValues.bloom = getReader(messageBloomFilename)
	p.messageBloomValues.values = getReader(messageValuesFilename)

	if p.ph.FormatVersion < 1 {
		p.oldBloomValues.bloom = getReader(oldBloomFilename)

		p.oldBloomValues.values = getReader(oldValuesFilename)
	} else {
		p.bloomValuesShards = make([]bloomValuesReaderAt, p.ph.BloomValuesShardsCount)
		for i := range p.bloomValuesShards {
			shard := &p.bloomValuesShards[i]

			bloomPath := getBloomFilePath("", uint64(i))
			shard.bloom = getReader(bloomPath)

			valuesPath := getValuesFilePath("", uint64(i))
			shard.values = getReader(valuesPath)
		}
	}

	p.initPrefetchFiles(allPartFiles, name)

	return &p
}

func mustOpenFilePart(pt *partition, path string) *part {
	var p part
	p.pt = pt
	p.path = path
	p.ph.mustReadMetadata(path)

	columnNamesPath := filepath.Join(path, columnNamesFilename)
	columnIdxsPath := filepath.Join(path, columnIdxsFilename)
	metaindexPath := filepath.Join(path, metaindexFilename)
	indexPath := filepath.Join(path, indexFilename)
	columnsHeaderIndexPath := filepath.Join(path, columnsHeaderIndexFilename)
	columnsHeaderPath := filepath.Join(path, columnsHeaderFilename)
	timestampsPath := filepath.Join(path, timestampsFilename)

	// Read columnNames
	if p.ph.FormatVersion >= 1 {
		columnNamesReader := filestream.MustOpen(columnNamesPath, true)
		p.columnNames, p.columnNameIDs = mustReadColumnNames(columnNamesReader)
		columnNamesReader.MustClose()
	}
	if p.ph.FormatVersion >= 3 {
		columnIdxsReader := filestream.MustOpen(columnIdxsPath, true)
		p.columnIdxs = mustReadColumnIdxs(columnIdxsReader, p.columnNames, p.ph.BloomValuesShardsCount)
		columnIdxsReader.MustClose()
	}

	// Read metaindex
	metaindexReader := filestream.MustOpen(metaindexPath, true)
	var mrs readerWithStats
	mrs.init(metaindexReader)
	p.indexBlockHeaders = mustReadIndexBlockHeaders(p.indexBlockHeaders[:0], &mrs)
	mrs.MustClose()

	// Open data files
	p.indexFile = mustOpenReaderAt(indexPath)
	if p.ph.FormatVersion >= 1 {
		p.columnsHeaderIndexFile = mustOpenReaderAt(columnsHeaderIndexPath)
	}
	p.columnsHeaderFile = mustOpenReaderAt(columnsHeaderPath)
	p.timestampsFile = mustOpenReaderAt(timestampsPath)

	// Open files with bloom filters and column values
	messageBloomFilterPath := filepath.Join(path, messageBloomFilename)
	p.messageBloomValues.bloom = mustOpenReaderAt(messageBloomFilterPath)

	messageValuesPath := filepath.Join(path, messageValuesFilename)
	p.messageBloomValues.values = mustOpenReaderAt(messageValuesPath)

	if p.ph.FormatVersion < 1 {
		bloomPath := filepath.Join(path, oldBloomFilename)
		p.oldBloomValues.bloom = mustOpenReaderAt(bloomPath)

		valuesPath := filepath.Join(path, oldValuesFilename)
		p.oldBloomValues.values = mustOpenReaderAt(valuesPath)
	} else {
		p.bloomValuesShards = make([]bloomValuesReaderAt, p.ph.BloomValuesShardsCount)
		for i := range p.bloomValuesShards {
			shard := &p.bloomValuesShards[i]

			bloomPath := getBloomFilePath(path, uint64(i))
			shard.bloom = mustOpenReaderAt(bloomPath)

			valuesPath := getValuesFilePath(path, uint64(i))
			shard.values = mustOpenReaderAt(valuesPath)
		}
	}

	return &p
}

func mustClosePart(p *part) {
	// Close files in parallel in order to speed up this operation
	// on high-latency storage systems such as NFS and Ceph.
	var cs []fs.MustCloser

	cs = append(cs, p.indexFile)
	if p.ph.FormatVersion >= 1 {
		cs = append(cs, p.columnsHeaderIndexFile)
	}
	cs = append(cs, p.columnsHeaderFile)
	cs = append(cs, p.timestampsFile)
	cs = p.messageBloomValues.appendClosers(cs)

	if p.ph.FormatVersion < 1 {
		cs = p.oldBloomValues.appendClosers(cs)
	} else {
		for i := range p.bloomValuesShards {
			cs = p.bloomValuesShards[i].appendClosers(cs)
		}
	}

	fs.MustCloseParallel(cs)

	p.pt = nil
}

func (p *part) getBloomValuesFileForColumnName(name string) *bloomValuesReaderAt {
	if name == "" {
		return &p.messageBloomValues
	}

	if p.ph.FormatVersion < 1 {
		return &p.oldBloomValues
	}
	if p.ph.FormatVersion < 3 {
		n := len(p.bloomValuesShards)
		shardIdx := uint64(0)
		if n > 1 {
			h := xxhash.Sum64(bytesutil.ToUnsafeBytes(name))
			shardIdx = h % uint64(n)
		}
		return &p.bloomValuesShards[shardIdx]
	}

	shardIdx, ok := p.columnIdxs[name]
	if !ok {
		logger.Panicf("BUG: unknown shard index for column %q; columnIdxs=%v", name, p.columnIdxs)
	}
	return &p.bloomValuesShards[shardIdx]
}

func getBloomFilePath(partPath string, shardIdx uint64) string {
	return filepath.Join(partPath, bloomFilename) + fmt.Sprintf("%d", shardIdx)
}

func getValuesFilePath(partPath string, shardIdx uint64) string {
	return filepath.Join(partPath, valuesFilename) + fmt.Sprintf("%d", shardIdx)
}

// mustOpenReaderAt opens the file at path for reading.
//
// Many search workers read the same part files concurrently on every block, so the read stats
// are collected locally per file instead of updating the global counters on every read.
func mustOpenReaderAt(path string) *fs.ReaderAt {
	r := fs.MustOpenReaderAt(path)
	r.SetUseLocalStats()
	return r
}

type bytesReadCloser struct {
	*bytes.Reader
	path string
}

func (r *bytesReadCloser) Path() string {
	return r.path
}

func (r *bytesReadCloser) MustClose() {}

func (p *part) initPrefetchFiles(allPartFiles map[string]uint64, name string) {
	var files, bloomFiles []prefetchFile
	prefix := name + "/"
	for f, size := range allPartFiles {
		rel, ok := strings.CutPrefix(f, prefix)
		if !ok || size == 0 || size > maxPrefetchFileSize {
			continue
		}
		wf := prefetchFile{path: filepath.Join(p.path, rel), size: int64(size)}
		if rel == indexFilename || rel == columnsHeaderIndexFilename || rel == columnsHeaderFilename {
			files = append(files, wf)
		} else if rel == messageBloomFilename || rel == oldBloomFilename || strings.HasPrefix(rel, bloomFilename) {
			bloomFiles = append(bloomFiles, wf)
		}
	}
	sortPrefetchFiles(files)
	sortPrefetchFiles(bloomFiles)
	p.prefetchFiles = files
	p.prefetchBloomFiles = bloomFiles
}

func sortPrefetchFiles(files []prefetchFile) {
	sort.Slice(files, func(i, j int) bool {
		return files[i].path < files[j].path
	})
}

func (p *part) getFilesToPrefetch(fields []string, allFields bool) []prefetchFile {
	files := slices.Clone(p.prefetchFiles)
	if allFields || p.ph.FormatVersion < 3 {
		return append(files, p.prefetchBloomFiles...)
	}
	for _, field := range fields {
		var path string
		if field == "" || field == "_msg" {
			path = filepath.Join(p.path, messageBloomFilename)
		} else if idx, ok := p.columnIdxs[field]; ok {
			path = getBloomFilePath(p.path, idx)
		}
		if path == "" {
			continue
		}
		isPath := func(f prefetchFile) bool {
			return f.path == path
		}
		if i := slices.IndexFunc(p.prefetchBloomFiles, isPath); i >= 0 && !slices.ContainsFunc(files, isPath) {
			files = append(files, p.prefetchBloomFiles[i])
		}
	}
	return files
}

func getFilterFields(f filter) (fields []string, allFields bool) {
	var pf prefixfilter.Filter
	f.updateNeededFields(&pf)
	fields, ok := pf.GetAllowStrings()
	return fields, !ok
}
