package vlstorage

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/cgroup"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/flagutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httpserver"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httputil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/objectstorage"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promauth"
	"github.com/VictoriaMetrics/metrics"

	"github.com/VictoriaMetrics/VictoriaLogs/app/vlstorage/netinsert"
	"github.com/VictoriaMetrics/VictoriaLogs/app/vlstorage/netselect"
	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

var (
	offloadDestination = flag.String("offload.destination", "", "Object storage path for offloaded partitions, e.g. s3://bucket/path/ . Must be set together with -offload.period")
	offloadCachePath   = flag.String("offload.cache.path", "", "Local cache path for reading offloaded data. Default is <-storageDataPath>/cache/objectstorage")
	offloadCacheSize   = flagutil.NewBytes("offload.cache.size", 0, "The maximum disk space usage at -offload.cache.path before older cache entries are automatically dropped")

	s3Endpoint              = flag.String("offload.s3.endpoint", "", "Custom endpoint for S3-compatible storages such as MinIO, RustFS or Ceph. AWS S3 is used if not set")
	s3TLSCAFile             = flag.String("offload.s3.tlsCAFile", "", "Optional path to TLS CA file for verifying -offload.s3.endpoint certificate. By default, system CA is used")
	s3TLSInsecureSkipVerify = flag.Bool("offload.s3.tlsInsecureSkipVerify", false, "Whether to skip TLS certificate verification when connecting to -offload.s3.endpoint")
	s3AccessKeyFile         = flag.String("offload.s3.accessKeyFile", "", "Optional path to file with S3 access key. If not set, credentials are obtained "+
		"from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, AWS_SHARED_CREDENTIALS_FILE, AWS_CONFIG_FILE, AWS_PROFILE env vars or instance roles. See also -offload.s3.secretKeyFile")
	offloadMaxUploadBytesPerSecond = flagutil.NewBytes("offload.maxUploadBytesPerSecond", 0, "The maximum upload speed to -offload.destination. There is no limit if it is set to 0")
	s3SecretKeyFile                = flag.String("offload.s3.secretKeyFile", "", "Optional path to file with S3 secret key. See also -offload.s3.accessKeyFile")
	s3ForcePathStyle               = flag.Bool("offload.s3.forcePathStyle", true, "Prefixing endpoint with bucket name when set false, true by default")
	offloadPeriod                  = flagutil.NewRetentionDuration("offload.period", "0", "Partitions with all the logs older than now-offload.period are moved to -offload.destination. "+
		"Logs older than now-offload.period are rejected during data ingestion. The minimum supported value is 1d (one day). "+
		"Offloading is disabled if set to 0. Must be set together with -offload.destination; see https://docs.victoriametrics.com/victorialogs/#object-storage")
	retentionPeriod = flagutil.NewRetentionDuration("retentionPeriod", "7d", "Log entries with timestamps older than now-retentionPeriod are automatically deleted; "+
		"log entries with timestamps outside the retention are also rejected during data ingestion; the minimum supported retention is 1d (one day); "+
		"see https://docs.victoriametrics.com/victorialogs/#retention ; see also -retention.maxDiskSpaceUsageBytes and -retention.maxDiskUsagePercent")

	defaultParallelReaders = flagutil.NewIntWithDynamicDefault("defaultParallelReaders", 2*cgroup.AvailableCPUs(), "2x CPU cores", "Default number of parallel data readers to use for executing every query; "+
		"higher number of readers may help increasing query performance on high-latency storage such as NFS or S3 at the cost of higher RAM usage; "+
		"see https://docs.victoriametrics.com/victorialogs/logsql/#parallel_readers-query-option")

	offloadParallelReaders = flagutil.NewIntWithDynamicDefault("offload.defaultParallelReaders", 8*cgroup.AvailableCPUs(), "8x CPU cores", "Default number of parallel data readers to use for offloaded partitions in every query; "+
		"offloaded partitions are read from object storage with high latency, so they benefit from more readers than local partitions; "+
		"see https://docs.victoriametrics.com/victorialogs/logsql/#parallel_readers-query-option")

	maxDiskSpaceUsageBytes = flagutil.NewBytes("retention.maxDiskSpaceUsageBytes", 0, "The maximum disk space usage at -storageDataPath before older per-day "+
		"partitions are automatically dropped; see https://docs.victoriametrics.com/victorialogs/#retention-by-disk-space-usage ; see also -retentionPeriod")
	maxDiskUsagePercent = flag.Int("retention.maxDiskUsagePercent", 0, "The maximum allowed disk usage percentage (1-100) for the filesystem that contains -storageDataPath before older per-day partitions are automatically dropped; mutually exclusive with -retention.maxDiskSpaceUsageBytes; see https://docs.victoriametrics.com/victorialogs/#percentage-based-disk-space-limit")
	futureRetention     = flagutil.NewRetentionDuration("futureRetention", "2d", "Log entries with timestamps bigger than now+futureRetention are rejected during data ingestion; "+
		"see https://docs.victoriametrics.com/victorialogs/#retention")
	maxBackfillAge = flagutil.NewRetentionDuration("maxBackfillAge", "0", "Log entries with timestamps older than now-maxBackfillAge are rejected during data ingestion; "+
		"see https://docs.victoriametrics.com/victorialogs/#backfilling")
	snapshotsMaxAge = flagutil.NewRetentionDuration("snapshotsMaxAge", "3d", "Snapshots are automatically deleted after the given duration if it is set to positive value. "+
		"Make sure that the backup process has enough time for backing up the snapshot before its' deletion. "+
		"See https://docs.victoriametrics.com/victorialogs/#how-to-remove-snapshots")
	storageDataPath = flag.String("storageDataPath", "victoria-logs-data", "Path to directory where to store VictoriaLogs data; "+
		"see https://docs.victoriametrics.com/victorialogs/#storage")
	inmemoryDataFlushInterval = flag.Duration("inmemoryDataFlushInterval", 5*time.Second, "The interval for guaranteed saving of in-memory data to disk. "+
		"The saved data survives unclean shutdowns such as OOM crash, hardware reset, SIGKILL, etc. "+
		"Bigger intervals may help increase the lifetime of flash storage with limited write cycles (e.g. Raspberry PI). "+
		"Smaller intervals increase disk IO load. Minimum supported value is 1s")
	logNewStreams = flag.Bool("logNewStreams", false, "Whether to log creation of new streams; this can be useful for debugging of high cardinality issues with log streams; "+
		"see https://docs.victoriametrics.com/victorialogs/keyconcepts/#stream-fields ; see also -logIngestedRows")
	logIngestedRows = flag.Bool("logIngestedRows", false, "Whether to log all the ingested log entries; this can be useful for debugging of data ingestion; "+
		"see https://docs.victoriametrics.com/victorialogs/data-ingestion/ ; see also -logNewStreams")
	minFreeDiskSpaceBytes = flagutil.NewBytes("storage.minFreeDiskSpaceBytes", 10e6, "The minimum free disk space at -storageDataPath after which "+
		"the storage stops accepting new data")

	logNewStreamsAuthKey = flagutil.NewPassword("logNewStreamsAuthKey", "authKey, which must be passed in query string to /internal/log_new_streams . It overrides -httpAuth.* . "+
		"See https://docs.victoriametrics.com/victorialogs/#logging-new-streams")
	forceMergeAuthKey = flagutil.NewPassword("forceMergeAuthKey", "authKey, which must be passed in query string to /internal/force_merge . It overrides -httpAuth.* . "+
		"See https://docs.victoriametrics.com/victorialogs/#forced-merge")
	forceFlushAuthKey = flagutil.NewPassword("forceFlushAuthKey", "authKey, which must be passed in query string to /internal/force_flush . It overrides -httpAuth.* . "+
		"See https://docs.victoriametrics.com/victorialogs/#forced-flush")

	partitionManageAuthKey = flagutil.NewPassword("partitionManageAuthKey", "authKey, which must be passed in query string to /internal/partition/* . It overrides -httpAuth.* . "+
		"See https://docs.victoriametrics.com/victorialogs/#partitions-lifecycle")

	storageNodeAddrs = flagutil.NewArrayString("storageNode", "Comma-separated list of TCP addresses for storage nodes to route the ingested logs to and to send select queries to. "+
		"If the list is empty, then the ingested logs are stored and queried locally from -storageDataPath")
	insertConcurrency        = flag.Int("insert.concurrency", 2, "The maximum number of concurrent data ingestion requests, which can be sent to every -storageNode; requests above this limit are re-routed to other -storageNode nodes")
	insertDisableCompression = flag.Bool("insert.disableCompression", false, "Whether to disable compression when sending the ingested data to -storageNode nodes. "+
		"Disabled compression reduces CPU usage at the cost of higher network usage")
	insertDrainTimeout = flag.Duration("insert.drainTimeout", 5*time.Second, "The maximum duration for draining the in-memory buffered logs to -storageNode nodes on graceful shutdown; "+
		"the logs, which cannot be drained within this duration, are dropped")
	selectDisableCompression = flag.Bool("select.disableCompression", false, "Whether to disable compression for select query responses received from -storageNode nodes. "+
		"Disabled compression reduces CPU usage at the cost of higher network usage")

	storageNodeUsername     = flagutil.NewArrayString("storageNode.username", "Optional basic auth username to use for the corresponding -storageNode")
	storageNodeUsernameFile = flagutil.NewArrayString("storageNode.usernameFile", "Optional path to basic auth username to use for the corresponding -storageNode. "+
		"The file is re-read every second")
	storageNodePassword     = flagutil.NewArrayString("storageNode.password", "Optional basic auth password to use for the corresponding -storageNode")
	storageNodePasswordFile = flagutil.NewArrayString("storageNode.passwordFile", "Optional path to basic auth password to use for the corresponding -storageNode. "+
		"The file is re-read every second")
	storageNodeBearerToken     = flagutil.NewArrayString("storageNode.bearerToken", "Optional bearer auth token to use for the corresponding -storageNode")
	storageNodeBearerTokenFile = flagutil.NewArrayString("storageNode.bearerTokenFile", "Optional path to bearer token file to use for the corresponding -storageNode. "+
		"The token is re-read from the file every second")

	storageNodeTLS = flagutil.NewArrayBool("storageNode.tls", "Whether to use TLS (HTTPS) protocol for communicating with the corresponding -storageNode. "+
		"By default communication is performed via HTTP")
	storageNodeTLSCAFile = flagutil.NewArrayString("storageNode.tlsCAFile", "Optional path to TLS CA file to use for verifying connections to the corresponding -storageNode. "+
		"By default, system CA is used")
	storageNodeTLSCertFile = flagutil.NewArrayString("storageNode.tlsCertFile", "Optional path to client-side TLS certificate file to use when connecting "+
		"to the corresponding -storageNode")
	storageNodeTLSKeyFile    = flagutil.NewArrayString("storageNode.tlsKeyFile", "Optional path to client-side TLS certificate key to use when connecting to the corresponding -storageNode")
	storageNodeTLSServerName = flagutil.NewArrayString("storageNode.tlsServerName", "Optional TLS server name to use for connections to the corresponding -storageNode. "+
		"By default, the server name from -storageNode is used")
	storageNodeTLSInsecureSkipVerify = flagutil.NewArrayBool("storageNode.tlsInsecureSkipVerify", "Whether to skip tls verification when connecting to the corresponding -storageNode")
)

var localStorage *logstorage.Storage
var localStorageMetrics *metrics.Set

var netstorageInsert *netinsert.Storage

var netstorageSelect *netselect.Storage

// Init initializes vlstorage.
//
// Stop must be called when vlstorage is no longer needed
func Init() {
	if len(*storageNodeAddrs) == 0 {
		initLocalStorage()
	} else {
		initNetworkStorage()
	}
}

func initLocalStorage() {
	if localStorage != nil {
		logger.Panicf("BUG: initLocalStorage() has been already called")
	}

	if retentionPeriod.Duration() < 24*time.Hour {
		logger.Fatalf("-retentionPeriod cannot be smaller than a day; got %s", retentionPeriod)
	}
	if *offloadDestination != "" && offloadPeriod.Duration() <= 0 {
		logger.Fatalf("-offload.destination=%q requires -offload.period to be set", *offloadDestination)
	}
	if d := offloadPeriod.Duration(); d > 0 {
		if *offloadDestination == "" {
			logger.Fatalf("-offload.period=%s requires -offload.destination to be set", offloadPeriod)
		}
		if d >= retentionPeriod.Duration() {
			logger.Fatalf("-offload.period=%s must be smaller than -retentionPeriod=%s, since partitions are deleted before being offloaded",
				offloadPeriod, retentionPeriod)
		}
		if d < 24*time.Hour {
			logger.Fatalf("-offload.period cannot be smaller than a day; got %s", offloadPeriod)
		}
	}
	if *offloadDestination != "" && (maxDiskSpaceUsageBytes.N > 0 || *maxDiskUsagePercent > 0) {
		logger.Fatalf("-retention.maxDiskSpaceUsageBytes and -retention.maxDiskUsagePercent are not compatible with -offload.destination")
	}
	// Validate mutually exclusive retention flags and their values
	if maxDiskSpaceUsageBytes.N > 0 && *maxDiskUsagePercent > 0 {
		logger.Fatalf("-retention.maxDiskSpaceUsageBytes and -retention.maxDiskUsagePercent cannot be set simultaneously")
	}
	if *maxDiskUsagePercent < 0 || *maxDiskUsagePercent > 100 {
		logger.Fatalf("-retention.maxDiskUsagePercent must be between 1 and 100; got %d", *maxDiskUsagePercent)
	}
	cfg := &logstorage.StorageConfig{
		ObjectStorage: objectstorage.Options{
			Destination: *offloadDestination,
			Cache: objectstorage.CacheOptions{
				MaxDiskSpaceUsageBytes: offloadCacheSize.N,
				Path:                   *offloadCachePath,
			},
			S3: objectstorage.S3Options{
				Endpoint:              *s3Endpoint,
				ForcePathStyle:        *s3ForcePathStyle,
				AccessKeyFile:         *s3AccessKeyFile,
				SecretKeyFile:         *s3SecretKeyFile,
				TLSCAFile:             *s3TLSCAFile,
				TLSInsecureSkipVerify: *s3TLSInsecureSkipVerify,
			},
		},
		Offload:                       offloadPeriod.Duration(),
		MaxOffloadBytesPerSecond:      offloadMaxUploadBytesPerSecond.N,
		Retention:                     retentionPeriod.Duration(),
		DefaultParallelReaders:        *defaultParallelReaders,
		DefaultOffloadParallelReaders: *offloadParallelReaders,
		MaxDiskSpaceUsageBytes:        maxDiskSpaceUsageBytes.N,
		MaxDiskUsagePercent:           *maxDiskUsagePercent,
		FlushInterval:                 *inmemoryDataFlushInterval,
		FutureRetention:               futureRetention.Duration(),
		MaxBackfillAge:                maxBackfillAge.Duration(),
		SnapshotsMaxAge:               snapshotsMaxAge.Duration(),
		LogNewStreams:                 *logNewStreams,
		LogIngestedRows:               *logIngestedRows,
		MinFreeDiskSpaceBytes:         minFreeDiskSpaceBytes.N,
	}
	logger.Infof("opening storage at -storageDataPath=%s", *storageDataPath)
	startTime := time.Now()
	localStorage = logstorage.MustOpenStorage(*storageDataPath, cfg)
	fs.RegisterPathFsMetrics(*storageDataPath)

	var ss logstorage.StorageStats
	localStorage.UpdateStats(&ss)
	logger.Infof("successfully opened storage in %.3f seconds; smallParts: %d; bigParts: %d; smallPartBlocks: %d; bigPartBlocks: %d; smallPartRows: %d; bigPartRows: %d; "+
		"smallPartSize: %d bytes; bigPartSize: %d bytes",
		time.Since(startTime).Seconds(), ss.SmallParts, ss.BigParts, ss.SmallPartBlocks, ss.BigPartBlocks, ss.SmallPartRowsCount, ss.BigPartRowsCount,
		ss.CompressedSmallPartSize, ss.CompressedBigPartSize)

	// register local storage metrics
	localStorageMetrics = metrics.NewSet()
	localStorageMetrics.RegisterMetricsWriter(func(w io.Writer) {
		writeStorageMetrics(w, localStorage)
	})
	metrics.RegisterSet(localStorageMetrics)
}

func initNetworkStorage() {
	if netstorageInsert != nil || netstorageSelect != nil {
		logger.Panicf("BUG: initNetworkStorage() has been already called")
	}

	authCfgs := make([]*promauth.Config, len(*storageNodeAddrs))
	isTLSs := make([]bool, len(*storageNodeAddrs))
	for i := range authCfgs {
		authCfgs[i] = newAuthConfigForStorageNode(i)
		isTLSs[i] = storageNodeTLS.GetOptionalArg(i)
	}

	logger.Infof("starting insert service for nodes %s", *storageNodeAddrs)
	netstorageInsert = netinsert.NewStorage(*storageNodeAddrs, authCfgs, isTLSs, *insertConcurrency, *insertDisableCompression, *insertDrainTimeout)

	logger.Infof("initializing select service for nodes %s", *storageNodeAddrs)
	netstorageSelect = netselect.NewStorage(*storageNodeAddrs, authCfgs, isTLSs, *selectDisableCompression)

	logger.Infof("initialized all the network services")
}

func newAuthConfigForStorageNode(argIdx int) *promauth.Config {
	username := storageNodeUsername.GetOptionalArg(argIdx)
	usernameFile := storageNodeUsernameFile.GetOptionalArg(argIdx)
	password := storageNodePassword.GetOptionalArg(argIdx)
	passwordFile := storageNodePasswordFile.GetOptionalArg(argIdx)
	var basicAuthCfg *promauth.BasicAuthConfig
	if username != "" || usernameFile != "" || password != "" || passwordFile != "" {
		basicAuthCfg = &promauth.BasicAuthConfig{
			Username:     username,
			UsernameFile: usernameFile,
			Password:     promauth.NewSecret(password),
			PasswordFile: passwordFile,
		}
	}

	token := storageNodeBearerToken.GetOptionalArg(argIdx)
	tokenFile := storageNodeBearerTokenFile.GetOptionalArg(argIdx)

	tlsCfg := &promauth.TLSConfig{
		CAFile:             storageNodeTLSCAFile.GetOptionalArg(argIdx),
		CertFile:           storageNodeTLSCertFile.GetOptionalArg(argIdx),
		KeyFile:            storageNodeTLSKeyFile.GetOptionalArg(argIdx),
		ServerName:         storageNodeTLSServerName.GetOptionalArg(argIdx),
		InsecureSkipVerify: storageNodeTLSInsecureSkipVerify.GetOptionalArg(argIdx),
	}

	opts := &promauth.Options{
		BasicAuth:       basicAuthCfg,
		BearerToken:     token,
		BearerTokenFile: tokenFile,
		TLSConfig:       tlsCfg,
	}
	ac, err := opts.NewConfig()
	if err != nil {
		logger.Panicf("FATAL: cannot populate auth config for storage node #%d: %s", argIdx, err)
	}

	return ac
}

// Stop stops vlstorage.
func Stop() {
	if localStorage != nil {
		metrics.UnregisterSet(localStorageMetrics, true)
		localStorageMetrics = nil

		localStorage.MustClose()
		localStorage = nil
	} else {
		netstorageInsert.MustStop()
		netstorageInsert = nil

		netstorageSelect.MustStop()
		netstorageSelect = nil
	}
}

// IsAuthKeyProtectedPath returns true for paths, which verify the corresponding -*AuthKey flag
// on their own at RequestHandler().
func IsAuthKeyProtectedPath(r *http.Request) bool {
	path := strings.ReplaceAll(r.URL.Path, "//", "/")
	return authKeyForPath(path) != nil
}

func authKeyForPath(path string) *flagutil.Password {
	switch path {
	case "/internal/log_new_streams":
		return logNewStreamsAuthKey
	case "/internal/force_merge":
		return forceMergeAuthKey
	case "/internal/force_flush":
		return forceFlushAuthKey
	case "/internal/partition/attach",
		"/internal/partition/detach",
		"/internal/partition/list",
		"/internal/partition/snapshot/create",
		"/internal/partition/snapshot/list",
		"/internal/partition/snapshot/delete",
		"/internal/partition/snapshot/delete_stale":
		return partitionManageAuthKey
	}
	return nil
}

// RequestHandler is a storage request handler.
func RequestHandler(w http.ResponseWriter, r *http.Request) bool {
	path := strings.ReplaceAll(r.URL.Path, "//", "/")

	// The paths reported by IsAuthKeyProtectedPath() must verify the -*AuthKey before any other check.
	if authKey := authKeyForPath(path); authKey != nil && !httpserver.CheckAuthFlag(w, r, authKey) {
		return true
	}

	if strings.HasPrefix(path, "/internal/") && !httpserver.CheckCSRF(w, r) {
		return true
	}

	switch path {
	case "/internal/log_new_streams":
		return processLogNewStreams(w, r)
	case "/internal/force_merge":
		return processForceMerge(w, r)
	case "/internal/force_flush", "/internal/rpc/force_flush":
		return processForceFlush(w, r)
	case "/internal/partition/attach":
		return processPartitionAttach(w, r)
	case "/internal/partition/detach":
		return processPartitionDetach(w, r)
	case "/internal/partition/list":
		return processPartitionList(w, r)
	case "/internal/partition/snapshot/create":
		return processPartitionSnapshotCreate(w, r)
	case "/internal/partition/snapshot/list":
		return processPartitionSnapshotList(w, r)
	case "/internal/partition/snapshot/delete":
		return processPartitionSnapshotDelete(w, r)
	case "/internal/partition/snapshot/delete_stale":
		return processPartitionSnapshotDeleteStale(w, r)
	}
	return false
}

func processLogNewStreams(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// logging of new streams is available only at local storage
		return false
	}

	seconds, err := httputil.GetInt(r, "seconds")
	if err != nil {
		httpserver.Errorf(w, r, "cannot parse 'seconds' query arg: %s", err)
		return true
	}
	if seconds <= 0 {
		seconds = 10
	}

	localStorage.EnableLogNewStreams(seconds)
	return true
}

func processForceMerge(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// Force merge isn't supported by non-local storage
		return false
	}

	// Run force merge in background
	partitionPrefix := r.FormValue("partition_prefix")
	readOnlyPartitions := localStorage.GetReadOnlyPartitions(partitionPrefix)
	if len(readOnlyPartitions) > 0 {
		httpserver.Errorf(w, r, "force merge for partition_prefix=%q was rejected due to found read-only partitions: [%s]", partitionPrefix, strings.Join(readOnlyPartitions, ","))
		return true
	}
	go func() {
		activeForceMerges.Inc()
		defer activeForceMerges.Dec()
		logger.Infof("forced merge for partition_prefix=%q has been started", partitionPrefix)
		startTime := time.Now()
		localStorage.MustForceMerge(partitionPrefix)
		logger.Infof("forced merge for partition_prefix=%q has been successfully finished in %.3f seconds", partitionPrefix, time.Since(startTime).Seconds())
	}()
	return true
}

func processForceFlush(w http.ResponseWriter, r *http.Request) bool {
	logger.Infof("flushing storage to make pending data available for reading")

	if localStorage == nil {
		netstorageInsert.DebugFlush()
		return true
	}

	localStorage.DebugFlush()
	return true
}

func processPartitionAttach(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}

	name := r.FormValue("name")
	if err := localStorage.PartitionAttach(name); err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return true
	}

	return true
}

func processPartitionDetach(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}

	name := r.FormValue("name")
	if err := localStorage.PartitionDetach(name); err != nil {
		httpserver.Errorf(w, r, "%s", err)
		return true
	}

	return true
}

func processPartitionList(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}

	ptNames := localStorage.PartitionList()
	if ptNames == nil {
		// This is needed in order to return `[]` instead of `null` to the client.
		ptNames = []string{}
	}

	writeJSONResponse(w, ptNames)
	return true
}

func processPartitionSnapshotCreate(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}
	partitionSnapshotCreateRequests.Inc()

	partitionPrefix := r.FormValue("partition_prefix")
	if partitionPrefix == "" {
		// Fall back to the deprecated argument.
		partitionPrefix = r.FormValue("name")
	}

	readOnlyPartitions := localStorage.GetReadOnlyPartitions(partitionPrefix)
	if len(readOnlyPartitions) > 0 {
		httpserver.Errorf(w, r, "snapshot creation for partition_prefix=%q was rejected due to found read-only partitions: [%s]", partitionPrefix, strings.Join(readOnlyPartitions, ","))
		return true
	}

	snapshotPaths := localStorage.PartitionSnapshotMustCreate(partitionPrefix)
	if snapshotPaths == nil {
		// This is needed in order to return `[]` instead of `null` to the client.
		snapshotPaths = []string{}
	}

	// Verify whether the client already closed the connection.
	// In this case it is better to drop the created snapshot, since the client isn't interested in it.
	if err := r.Context().Err(); err != nil {
		for _, snapshotPath := range snapshotPaths {
			logger.Infof("deleting already created snapshot at %s because the client canceled the request", snapshotPath)
			if err := localStorage.PartitionSnapshotDelete(snapshotPath); err != nil {
				logger.Warnf("cannot delete already created snapshot: %s", err)
				continue
			}
		}
		return true
	}

	writeJSONResponse(w, snapshotPaths)
	return true
}

func processPartitionSnapshotList(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}

	snapshotPaths := localStorage.PartitionSnapshotList()
	if snapshotPaths == nil {
		// This is needed in order to return `[]` instead of `null` to the client.
		snapshotPaths = []string{}
	}

	writeJSONResponse(w, snapshotPaths)
	return true
}

func processPartitionSnapshotDelete(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}
	partitionSnapshotDeleteRequests.Inc()

	snapshotPath := r.FormValue("path")
	if snapshotPath == "" {
		partitionSnapshotDeleteErrors.Inc()
		httpserver.Errorf(w, r, "missing `path` query arg")
		return true
	}

	if err := localStorage.PartitionSnapshotDelete(snapshotPath); err != nil {
		partitionSnapshotDeleteErrors.Inc()
		httpserver.Errorf(w, r, "%s", err)
		return true
	}

	w.WriteHeader(http.StatusNoContent)
	return true
}

func processPartitionSnapshotDeleteStale(w http.ResponseWriter, r *http.Request) bool {
	if localStorage == nil {
		// There are no partitions in non-local storage
		return false
	}

	maxAge := snapshotsMaxAge.Duration()
	maxAgeStr := r.FormValue("max_age")
	if maxAgeStr != "" {
		var d flagutil.RetentionDuration
		if err := d.Set(maxAgeStr); err != nil {
			httpserver.Errorf(w, r, "cannot parse max_age=%q: %s", maxAgeStr, err)
			return true
		}
		maxAge = d.Duration()
	}
	if maxAge <= 0 {
		// Nothing to delete.
		fmt.Fprintf(w, `[]`)
		return true
	}

	deletedSnapshotPaths := localStorage.MustDeleteStalePartitionSnapshots(maxAge)
	if deletedSnapshotPaths == nil {
		// This is needed in order to return `[]` instead of `null` to the client.
		deletedSnapshotPaths = []string{}
	}

	writeJSONResponse(w, deletedSnapshotPaths)
	return true
}

func writeJSONResponse(w http.ResponseWriter, response any) {
	responseBody, err := json.Marshal(response)
	if err != nil {
		logger.Panicf("BUG: unexpected error when marshaling response %T: %s", response, err)
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(responseBody)
}

// Storage implements insertutil.LogRowsStorage interface
type Storage struct{}

// CanWriteData returns non-nil error if it cannot write data to vlstorage
func (*Storage) CanWriteData() error {
	if localStorage == nil {
		// The data can be always written in non-local mode.
		return nil
	}

	if localStorage.IsReadOnly() {
		return &httpserver.ErrorWithStatusCode{
			Err: fmt.Errorf("cannot add rows into storage in read-only mode; the storage can be in read-only mode "+
				"because of lack of free disk space at -storageDataPath=%s", *storageDataPath),
			StatusCode: http.StatusServiceUnavailable,
		}
	}
	return nil
}

// MustAddRows adds lr to vlstorage
//
// It is advised to call CanWriteData() before calling MustAddRows()
func (*Storage) MustAddRows(lr *logstorage.LogRows) {
	if localStorage != nil {
		// Store lr in the local storage.
		localStorage.MustAddRows(lr)
	} else {
		// Store lr across the remote storage nodes.
		lr.ForEachRow(netstorageInsert.AddRow)
	}
}

// RunQuery runs the given qctx and calls writeBlock for the returned data blocks
func RunQuery(qctx *logstorage.QueryContext, writeBlock logstorage.WriteDataBlockFunc) error {
	if localStorage != nil {
		return localStorage.RunQuery(qctx, writeBlock)
	}

	return netstorageSelect.RunQuery(qctx, writeBlock)
}

// GetFieldNames executes qctx and returns field names seen in results.
//
// If the filter isn't empty, then only the field names containing the filter substring are returned.
func GetFieldNames(qctx *logstorage.QueryContext, filter string) ([]logstorage.ValueWithHits, error) {
	if localStorage != nil {
		return localStorage.GetFieldNames(qctx, filter)
	}
	return netstorageSelect.GetFieldNames(qctx, filter)
}

// GetFieldValues executes the given qctx and returns unique values for the fieldName seen in results.
//
// If the filter isn't empty, then only the field values containing the filter substring are returned.
//
// If limit > 0, then up to limit unique values are returned.
func GetFieldValues(qctx *logstorage.QueryContext, fieldName, filter string, limit uint64) ([]logstorage.ValueWithHits, error) {
	if localStorage != nil {
		return localStorage.GetFieldValues(qctx, fieldName, filter, limit)
	}
	return netstorageSelect.GetFieldValues(qctx, fieldName, filter, limit)
}

// GetStreamFieldNames executes the given qctx and returns stream field names seen in results.
//
// If the filter is non-empty, then only the field names containing the filter substring are returned.
func GetStreamFieldNames(qctx *logstorage.QueryContext, filter string) ([]logstorage.ValueWithHits, error) {
	if localStorage != nil {
		return localStorage.GetStreamFieldNames(qctx, filter)
	}
	return netstorageSelect.GetStreamFieldNames(qctx, filter)
}

// GetStreamFieldValues executes the given qctx and returns stream field values for the given fieldName seen in results.
//
// If the filter is non-empty, then only the field values containing the filter substring are returned.
//
// If limit > 0, then up to limit unique stream field values are returned.
func GetStreamFieldValues(qctx *logstorage.QueryContext, fieldName, filter string, limit uint64) ([]logstorage.ValueWithHits, error) {
	if localStorage != nil {
		return localStorage.GetStreamFieldValues(qctx, fieldName, filter, limit)
	}
	return netstorageSelect.GetStreamFieldValues(qctx, fieldName, filter, limit)
}

// GetStreams executes the given qctx and returns streams seen in query results.
//
// If limit > 0, then up to limit unique streams are returned.
func GetStreams(qctx *logstorage.QueryContext, limit uint64) ([]logstorage.ValueWithHits, error) {
	if localStorage != nil {
		return localStorage.GetStreams(qctx, limit)
	}
	return netstorageSelect.GetStreams(qctx, limit)
}

// GetStreamIDs executes the given qctx and returns streamIDs seen in query results.
//
// If limit > 0, then up to limit unique streamIDs are returned.
func GetStreamIDs(qctx *logstorage.QueryContext, limit uint64) ([]logstorage.ValueWithHits, error) {
	if localStorage != nil {
		return localStorage.GetStreamIDs(qctx, limit)
	}
	return netstorageSelect.GetStreamIDs(qctx, limit)
}

// DeleteRunTask starts deletion of logs for the given filter f for the given tenantIDs.
//
// The taskID and timestamp are tracked in the list of tasks returned by DeleteActiveTasks().
func DeleteRunTask(ctx context.Context, taskID string, timestamp int64, tenantIDs []logstorage.TenantID, f *logstorage.Filter) error {
	logger.Infof("starting deleting logs for task_id=%q, filter=%q, tenantIDs=%s", taskID, f, tenantIDs)

	if localStorage != nil {
		return localStorage.DeleteRunTask(ctx, taskID, timestamp, tenantIDs, f)
	}
	return netstorageSelect.DeleteRunTask(ctx, taskID, timestamp, tenantIDs, f)
}

// DeleteStopTask stops delete task with the given taskID.
func DeleteStopTask(ctx context.Context, taskID string) error {
	logger.Infof("stopping delete task with task_id=%q", taskID)

	var err error
	if localStorage != nil {
		err = localStorage.DeleteStopTask(ctx, taskID)
	} else {
		err = netstorageSelect.DeleteStopTask(ctx, taskID)
	}
	if err == nil {
		logger.Infof("the delete task with task_id=%q has been stopped", taskID)
	}
	return err
}

// DeleteActiveTasks returns a list of active deletion tasks started via DeleteRunTask().
func DeleteActiveTasks(ctx context.Context) ([]*logstorage.DeleteTask, error) {
	if localStorage != nil {
		return localStorage.DeleteActiveTasks(ctx)
	}
	return netstorageSelect.DeleteActiveTasks(ctx)
}

// GetTenantIDs returns sorted tenantIDs on the [start..end] time range.
func GetTenantIDs(ctx context.Context, start, end int64) ([]logstorage.TenantID, error) {
	if localStorage != nil {
		return localStorage.GetTenantIDs(ctx, start, end)
	}
	return netstorageSelect.GetTenantIDs(ctx, start, end)
}

func writeStorageMetrics(w io.Writer, strg *logstorage.Storage) {
	var ss logstorage.StorageStats
	strg.UpdateStats(&ss)

	if ss.MaxDiskSpaceUsageBytes > 0 {
		metrics.WriteGaugeUint64(w, fmt.Sprintf(`vl_max_disk_space_usage_bytes{path=%q}`, *storageDataPath), uint64(ss.MaxDiskSpaceUsageBytes))
	}
	metrics.WriteGaugeUint64(w, fmt.Sprintf(`vl_free_disk_space_bytes{path=%q}`, *storageDataPath), fs.MustGetFreeSpace(*storageDataPath))
	metrics.WriteGaugeUint64(w, fmt.Sprintf(`vl_total_disk_space_bytes{path=%q}`, *storageDataPath), fs.MustGetTotalSpace(*storageDataPath))

	isReadOnly := uint64(0)
	if ss.IsReadOnly {
		isReadOnly = 1
	}
	metrics.WriteGaugeUint64(w, fmt.Sprintf(`vl_storage_is_read_only{path=%q}`, *storageDataPath), isReadOnly)

	metrics.WriteGaugeUint64(w, `vl_active_merges{type="storage/inmemory"}`, ss.ActiveInmemoryMerges)
	metrics.WriteGaugeUint64(w, `vl_active_merges{type="storage/small"}`, ss.ActiveSmallMerges)
	metrics.WriteGaugeUint64(w, `vl_active_merges{type="storage/big"}`, ss.ActiveBigMerges)
	metrics.WriteGaugeUint64(w, `vl_active_merges{type="indexdb/inmemory"}`, ss.IndexdbActiveInmemoryMerges)
	metrics.WriteGaugeUint64(w, `vl_active_merges{type="indexdb/file"}`, ss.IndexdbActiveFileMerges)

	metrics.WriteCounterUint64(w, `vl_merges_total{type="storage/inmemory"}`, ss.InmemoryMergesCount)
	metrics.WriteCounterUint64(w, `vl_merges_total{type="storage/small"}`, ss.SmallMergesCount)
	metrics.WriteCounterUint64(w, `vl_merges_total{type="storage/big"}`, ss.BigMergesCount)
	metrics.WriteCounterUint64(w, `vl_merges_total{type="indexdb/inmemory"}`, ss.IndexdbInmemoryMergesCount)
	metrics.WriteCounterUint64(w, `vl_merges_total{type="indexdb/file"}`, ss.IndexdbFileMergesCount)

	metrics.WriteCounterUint64(w, `vl_rows_merged_total{type="storage/inmemory"}`, ss.InmemoryRowsMerged)
	metrics.WriteCounterUint64(w, `vl_rows_merged_total{type="storage/small"}`, ss.SmallRowsMerged)
	metrics.WriteCounterUint64(w, `vl_rows_merged_total{type="storage/big"}`, ss.BigRowsMerged)
	metrics.WriteCounterUint64(w, `vl_rows_merged_total{type="indexdb/inmemory"}`, ss.IndexdbInmemoryItemsMerged)
	metrics.WriteCounterUint64(w, `vl_rows_merged_total{type="indexdb/file"}`, ss.IndexdbFileItemsMerged)

	metrics.WriteGaugeUint64(w, `vl_storage_rows{type="storage/inmemory"}`, ss.InmemoryRowsCount)
	metrics.WriteGaugeUint64(w, `vl_storage_rows{type="storage/small"}`, ss.SmallPartRowsCount)
	metrics.WriteGaugeUint64(w, `vl_storage_rows{type="storage/big"}`, ss.BigPartRowsCount)

	metrics.WriteGaugeUint64(w, `vl_storage_parts{type="storage/inmemory"}`, ss.InmemoryParts)
	metrics.WriteGaugeUint64(w, `vl_storage_parts{type="storage/small"}`, ss.SmallParts)
	metrics.WriteGaugeUint64(w, `vl_storage_parts{type="storage/big"}`, ss.BigParts)

	metrics.WriteGaugeUint64(w, `vl_storage_blocks{type="storage/inmemory"}`, ss.InmemoryBlocks)
	metrics.WriteGaugeUint64(w, `vl_storage_blocks{type="storage/small"}`, ss.SmallPartBlocks)
	metrics.WriteGaugeUint64(w, `vl_storage_blocks{type="storage/big"}`, ss.BigPartBlocks)

	metrics.WriteGaugeUint64(w, `vl_pending_rows{type="storage"}`, ss.PendingRows)
	metrics.WriteGaugeUint64(w, `vl_pending_rows{type="indexdb"}`, ss.IndexdbPendingItems)

	metrics.WriteGaugeUint64(w, `vl_partitions`, ss.PartitionsCount)
	metrics.WriteGaugeUint64(w, `vl_snapshots`, ss.SnapshotsCount)
	metrics.WriteCounterUint64(w, `vl_streams_created_total`, ss.StreamsCreatedTotal)

	metrics.WriteGaugeUint64(w, `vl_indexdb_rows`, ss.IndexdbItemsCount)
	metrics.WriteGaugeUint64(w, `vl_indexdb_parts`, ss.IndexdbPartsCount)
	metrics.WriteGaugeUint64(w, `vl_indexdb_blocks`, ss.IndexdbBlocksCount)

	metrics.WriteGaugeUint64(w, `vl_data_size_bytes{type="indexdb"}`, ss.IndexdbSizeBytes)
	metrics.WriteGaugeUint64(w, `vl_data_size_bytes{type="storage"}`, ss.CompressedInmemorySize+ss.CompressedSmallPartSize+ss.CompressedBigPartSize)

	metrics.WriteGaugeUint64(w, `vl_objectstorage_data_size_bytes{type="indexdb"}`, ss.IndexdbStats.RemoteSizeBytes)
	metrics.WriteGaugeUint64(w, `vl_objectstorage_data_size_bytes{type="storage"}`, ss.DatadbStats.RemoteSizeBytes)

	metrics.WriteGaugeUint64(w, `vl_compressed_data_size_bytes{type="storage/inmemory"}`, ss.CompressedInmemorySize)
	metrics.WriteGaugeUint64(w, `vl_compressed_data_size_bytes{type="storage/small"}`, ss.CompressedSmallPartSize)
	metrics.WriteGaugeUint64(w, `vl_compressed_data_size_bytes{type="storage/big"}`, ss.CompressedBigPartSize)

	metrics.WriteGaugeUint64(w, `vl_uncompressed_data_size_bytes{type="storage/inmemory"}`, ss.UncompressedInmemorySize)
	metrics.WriteGaugeUint64(w, `vl_uncompressed_data_size_bytes{type="storage/small"}`, ss.UncompressedSmallPartSize)
	metrics.WriteGaugeUint64(w, `vl_uncompressed_data_size_bytes{type="storage/big"}`, ss.UncompressedBigPartSize)

	if ss.MinTimestamp != math.MinInt64 {
		metrics.WriteGaugeFloat64(w, `vl_storage_log_min_timestamp_seconds`, float64(ss.MinTimestamp/1e9))
	}
	if ss.MaxTimestamp != math.MaxInt64 {
		metrics.WriteGaugeFloat64(w, `vl_storage_log_max_timestamp_seconds`, float64(ss.MaxTimestamp/1e9))
	}

	metrics.WriteCounterUint64(w, `vl_rows_dropped_total{reason="too_big_timestamp"}`, ss.RowsDroppedTooBigTimestamp)
	metrics.WriteCounterUint64(w, `vl_rows_dropped_total{reason="too_small_timestamp"}`, ss.RowsDroppedTooSmallTimestamp)
}

var activeForceMerges = metrics.NewCounter("vl_active_force_merges")

var (
	partitionSnapshotCreateRequests = metrics.NewCounter(`vl_http_requests_total{path="/internal/partition/snapshot/create"}`)

	partitionSnapshotDeleteRequests = metrics.NewCounter(`vl_http_requests_total{path="/internal/partition/snapshot/delete"}`)
	partitionSnapshotDeleteErrors   = metrics.NewCounter(`vl_http_errors_total{path="/internal/partition/snapshot/delete"}`)
)
