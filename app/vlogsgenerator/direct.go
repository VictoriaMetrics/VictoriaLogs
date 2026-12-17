package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/objectstorage"
)

var (
	cloneDays = flag.Int("clone.days", 0, "The total number of consecutive daily partitions to create when -addr points to object storage (s3:// or fs://), starting from the first generated day; "+
		"the generated partitions are cloned round-robin into these days; the first generated days keep their own data; it must be at least the number of generated days; "+
		"by default the generated partitions are uploaded as is")
	forceMerge = flag.Bool("forceMerge", false, "Whether to merge all the parts of the generated partitions into a single part before uploading them when -addr points to object storage; "+
		"by default the parts are uploaded as is")
	clonePartCopies  = flag.Int("clone.partCopies", 1, "The number of copies of every datadb part inside each uploaded partition when -addr points to object storage; use it for generating many files per partition")
	cloneDayWorkers  = flag.Int("clone.dayWorkers", 4, "The number of partitions to upload concurrently")
	cloneFileWorkers = flag.Int("clone.fileWorkers", 8, "The number of files to upload concurrently per partition")

	s3Endpoint  = flag.String("s3.endpoint", "", "Custom S3 endpoint for -addr=s3://...")
	s3AccessKey = flag.String("s3.accessKeyFile", "", "Path to file with S3 access key for -addr=s3://...")
	s3SecretKey = flag.String("s3.secretKeyFile", "", "Path to file with S3 secret key for -addr=s3://...")
	s3PathStyle = flag.Bool("s3.forcePathStyle", true, "Use path-style S3 addressing for -addr=s3://...")
	s3TLSCAFile = flag.String("s3.tlsCAFile", "", "Path to TLS CA file for -addr=s3://...")
	s3TLSSkip   = flag.Bool("s3.tlsInsecureSkipVerify", false, "Skip TLS certificate verification for -addr=s3://...")
)

const (
	partsFilename  = "parts.json"
	datadbDirname  = "datadb"
	indexdbDirname = "indexdb"
)

func isObjectStorageAddr(addr string) bool {
	return strings.HasPrefix(addr, "s3://") || strings.HasPrefix(addr, "fs://")
}

func runDirect(cfg *workerConfig) {
	if *cloneDays < 0 || *clonePartCopies <= 0 || *cloneDayWorkers <= 0 || *cloneFileWorkers <= 0 {
		logger.Fatalf("-clone.partCopies, -clone.dayWorkers and -clone.fileWorkers must be bigger than 0 and -clone.days cannot be negative")
	}

	tmpDir, err := os.MkdirTemp("", "vlogsgenerator-data-")
	if err != nil {
		logger.Fatalf("cannot create temporary directory for the generated data: %s", err)
	}
	defer os.RemoveAll(tmpDir)

	generateToStorage(cfg, tmpDir)

	partitionsDir := filepath.Join(tmpDir, "partitions")
	des, err := os.ReadDir(partitionsDir)
	if err != nil {
		logger.Fatalf("cannot read generated partitions: %s", err)
	}
	var names []string
	for _, de := range des {
		if de.IsDir() {
			names = append(names, de.Name())
		}
	}
	if len(names) == 0 {
		logger.Fatalf("no partitions were generated; check -start and -end")
	}
	if *cloneDays > 0 && *cloneDays < len(names) {
		logger.Fatalf("-clone.days=%d cannot be smaller than the number of generated partitions %d: %s", *cloneDays, len(names), names)
	}

	cacheDir := filepath.Join(tmpDir, "cache")
	objFS := objectstorage.New(cacheDir, objectstorage.Options{
		Destination: *addr,
		Cache:       objectstorage.CacheOptions{Path: cacheDir},
		S3: objectstorage.S3Options{
			Endpoint:              *s3Endpoint,
			ForcePathStyle:        *s3PathStyle,
			AccessKeyFile:         *s3AccessKey,
			SecretKeyFile:         *s3SecretKey,
			TLSCAFile:             *s3TLSCAFile,
			TLSInsecureSkipVerify: *s3TLSSkip,
		},
	})
	defer objFS.MustClose()

	type upload struct {
		srcDir string
		name   string
	}
	var uploads []upload
	if *cloneDays == 0 {
		for _, name := range names {
			uploads = append(uploads, upload{srcDir: filepath.Join(partitionsDir, name), name: name})
		}
	} else {
		firstDay, err := time.Parse("20060102", names[0])
		if err != nil {
			logger.Fatalf("cannot parse generated partition name %q: %s", names[0], err)
		}
		for i := range *cloneDays {
			uploads = append(uploads, upload{
				srcDir: filepath.Join(partitionsDir, names[i%len(names)]),
				name:   firstDay.AddDate(0, 0, i).Format("20060102"),
			})
		}
	}

	logger.Infof("uploading %d partitions with %d copies of every datadb part to -addr=%s", len(uploads), *clonePartCopies, *addr)
	startTime := time.Now()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var done int
	ch := make(chan struct{}, *cloneDayWorkers)
	for _, u := range uploads {
		ch <- struct{}{}
		wg.Go(func() {
			defer func() {
				<-ch
			}()
			if err := clonePartition(objFS, u.srcDir, u.name); err != nil {
				logger.Fatalf("cannot upload partition %s: %s", u.name, err)
			}
			mu.Lock()
			done++
			if done%10 == 0 || done == len(uploads) {
				logger.Infof("%d/%d partitions uploaded in %s", done, len(uploads), time.Since(startTime).Round(time.Second))
			}
			mu.Unlock()
		})
	}
	wg.Wait()
}

func generateToStorage(cfg *workerConfig, path string) {
	s := logstorage.MustOpenStorage(path, &logstorage.StorageConfig{
		Retention:       100 * 365 * 24 * time.Hour,
		FutureRetention: 100 * 365 * 24 * time.Hour,
		MaxBackfillAge:  100 * 365 * 24 * time.Hour,
		FlushInterval:   time.Second,
	})

	logger.Infof("generating logs to the temporary storage at %s", path)
	var wg sync.WaitGroup
	for workerID := range *workers {
		wg.Go(func() {
			pr, pw := io.Pipe()
			go func() {
				bw := bufio.NewWriterSize(&statWriter{w: pw}, 1024*1024)
				generateLogs(bw, workerID, cfg.activeStreams, cfg.totalStreams)
				_ = bw.Flush()
				_ = pw.Close()
			}()
			ingestJSONLines(s, pr)
		})
	}
	wg.Wait()

	s.DebugFlush()
	if *forceMerge {
		logger.Infof("merging the generated parts")
		s.MustForceMerge("")
	}
	s.MustClose()
}

func ingestJSONLines(s *logstorage.Storage, r io.Reader) {
	lr := logstorage.GetLogRows([]string{"host", "worker_id"}, nil, nil, nil, "")
	defer logstorage.PutLogRows(lr)
	p := logstorage.GetJSONParser()
	defer logstorage.PutJSONParser(p)

	flush := func() {
		if lr.RowsCount() > 0 {
			s.MustAddRows(lr)
			lr.ResetKeepSettings()
		}
	}

	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 1024*1024)
	for sc.Scan() {
		if err := p.ParseLogMessage(sc.Bytes(), nil, ""); err != nil {
			logger.Fatalf("cannot parse generated log entry: %s", err)
		}
		fields := p.Fields
		var timestamp int64
		for i := range fields {
			if fields[i].Name != "_time" {
				continue
			}
			ts, ok := logstorage.TryParseTimestampRFC3339Nano(fields[i].Value)
			if !ok {
				logger.Fatalf("cannot parse generated _time=%q", fields[i].Value)
			}
			timestamp = ts
			fields = append(fields[:i], fields[i+1:]...)
			break
		}
		lr.MustAdd(logstorage.TenantID{}, timestamp, fields, -1)
		if lr.RowsCount() >= 2000 {
			flush()
		}
	}
	if err := sc.Err(); err != nil {
		logger.Fatalf("cannot read generated log entries: %s", err)
	}
	flush()
}

func clonePartition(objFS objectstorage.FS, srcDir, name string) error {
	datadbParts := mustReadPartNames(filepath.Join(srcDir, datadbDirname))
	indexdbParts := mustReadPartNames(filepath.Join(srcDir, indexdbDirname))

	remote := path.Join("partitions", name)
	marker := path.Join(remote, datadbDirname, partsFilename)
	ok, err := objFS.IsFileExist(marker)
	if err != nil {
		return err
	}
	if ok {
		return nil
	}

	var tasks []func() error
	var datadbNames []string
	for _, p := range datadbParts {
		for c := range *clonePartCopies {
			dstName := p
			if c > 0 {
				dstName = fmt.Sprintf("%s-c%d", p, c)
			}
			datadbNames = append(datadbNames, dstName)
			tasks = append(tasks, uploadPartTasks(objFS, filepath.Join(srcDir, datadbDirname, p), path.Join(remote, datadbDirname, dstName))...)
		}
	}
	for _, p := range indexdbParts {
		tasks = append(tasks, uploadPartTasks(objFS, filepath.Join(srcDir, indexdbDirname, p), path.Join(remote, indexdbDirname, p))...)
	}
	if err := runParallel(tasks, *cloneFileWorkers); err != nil {
		return err
	}

	indexdbData, err := os.ReadFile(filepath.Join(srcDir, indexdbDirname, partsFilename))
	if err != nil {
		return err
	}
	if err := writeBytes(objFS, path.Join(remote, indexdbDirname, partsFilename), indexdbData); err != nil {
		return err
	}
	datadbData, err := json.Marshal(datadbNames)
	if err != nil {
		return err
	}
	return writeBytes(objFS, marker, datadbData)
}

func uploadPartTasks(objFS objectstorage.FS, localDir, remoteDir string) []func() error {
	des, err := os.ReadDir(localDir)
	if err != nil {
		logger.Fatalf("cannot read %s: %s", localDir, err)
	}
	var tasks []func() error
	for _, de := range des {
		localPath := filepath.Join(localDir, de.Name())
		remotePath := path.Join(remoteDir, de.Name())
		tasks = append(tasks, func() error {
			f, err := os.Open(localPath)
			if err != nil {
				return err
			}
			defer f.Close()
			return objFS.WriteFile(remotePath, f)
		})
	}
	return tasks
}

func runParallel(tasks []func() error, workers int) error {
	var wg sync.WaitGroup
	errs := make([]error, len(tasks))
	ch := make(chan struct{}, workers)
	for i, t := range tasks {
		ch <- struct{}{}
		wg.Go(func() {
			defer func() {
				<-ch
			}()
			errs[i] = t()
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func writeBytes(objFS objectstorage.FS, remotePath string, data []byte) error {
	return objFS.WriteFile(remotePath, bytes.NewReader(data))
}

func mustReadPartNames(dir string) []string {
	p := filepath.Join(dir, partsFilename)
	data, err := os.ReadFile(p)
	if err != nil {
		logger.Fatalf("cannot read %s: %s", p, err)
	}
	var names []string
	if err := json.Unmarshal(data, &names); err != nil {
		logger.Fatalf("cannot parse %s: %s", p, err)
	}
	return names
}
