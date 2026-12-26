package netinsert

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding/zstd"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fasttime"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httputil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promauth"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/timerpool"
	"github.com/VictoriaMetrics/metrics"
	"github.com/valyala/fastrand"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

// the maximum duration for a single request to a storage node.
const sendTimeout = time.Minute

// the maximum size of a single data block sent to storage node.
const maxInsertBlockSize = 2 * 1024 * 1024

// ProtocolVersion is the version of the data ingestion protocol.
//
// It must be changed every time the data encoding at /internal/rpc/insert HTTP endpoint is changed.
const ProtocolVersion = "v1"

// Storage is a network storage for sending data to remote storage nodes in the cluster.
type Storage struct {
	sns []*storageNode

	disableCompression bool

	drainTimeout time.Duration

	srt *streamRowsTracker

	pendingDataBuffers chan *bytesutil.ByteBuffer

	stopCh chan struct{}

	sendCtx    context.Context
	sendCancel context.CancelFunc

	wg sync.WaitGroup
}

type storageNode struct {
	// scheme is http or https scheme to communicate with addr
	scheme string

	// addr is TCP address of storage node to send the ingested data to
	addr string

	// s is a storage, which holds the given storageNode
	s *Storage

	// c is an http client used for sending data blocks to addr.
	c *http.Client

	// ac is auth config used for setting request headers such as Authorization and Host.
	ac *promauth.Config

	// placementElement is the placement element for the logs sent to addr.
	placementElement string

	// pendingDataMu protects pendingData, pendingDataPlacement and pendingDataLastFlush.
	pendingDataMu sync.Mutex
	pendingData   *bytesutil.ByteBuffer

	// pendingDataPlacement is the placement for the logs in pendingData.
	pendingDataPlacement string

	pendingDataLastFlush time.Time

	// sendErrors counts failed send attempts for this storage node.
	sendErrors *metrics.Counter

	// disabledUntil contains unix timestamp until the storageNode is disabled for data writing.
	disabledUntil atomic.Uint64

	// isReachable is set to true if the given storageNode is available for data writing.
	isReachable atomic.Bool

	// concurrencyCh limits the number of concurrent in-flight insert requests to addr.
	// When it is full, the data is re-routed to less busy storage nodes.
	concurrencyCh chan struct{}

	// concurrencyLimitReached counts insert requests rejected because concurrencyCh is full.
	concurrencyLimitReached *metrics.Counter
}

func newStorageNode(s *Storage, addr string, ac *promauth.Config, isTLS bool, concurrency int) *storageNode {
	tr := httputil.NewTransport(false, "vlinsert_backend")
	tr.TLSHandshakeTimeout = 20 * time.Second
	tr.DisableCompression = true

	// Set the idle connection timeout to the value smaller than the default timeout at the server side
	// (60 seconds - see -http.idleConnTimeout) in order to avoid EOF errors.
	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1440
	tr.IdleConnTimeout = 5 * time.Second

	scheme := "http"
	if isTLS {
		scheme = "https"
	}

	sn := &storageNode{
		scheme: scheme,
		addr:   addr,
		s:      s,
		c: &http.Client{
			Transport: ac.NewRoundTripper(tr),
			Timeout:   sendTimeout,
		},
		ac: ac,

		sendErrors: metrics.GetOrCreateCounter(fmt.Sprintf(`vl_insert_remote_send_errors_total{addr=%q}`, addr)),

		pendingData: &bytesutil.ByteBuffer{},

		concurrencyCh:           make(chan struct{}, concurrency),
		concurrencyLimitReached: metrics.GetOrCreateCounter(fmt.Sprintf(`vl_insert_remote_concurrency_limit_reached_total{addr=%q}`, addr)),
	}

	sn.isReachable.Store(true)

	s.wg.Go(sn.backgroundFlusher)

	_ = metrics.GetOrCreateGauge(fmt.Sprintf(`vl_insert_remote_is_reachable{addr=%q}`, addr), func() float64 {
		if sn.isReachable.Load() {
			return 1
		}
		return 0
	})

	return sn
}

func (sn *storageNode) backgroundFlusher() {
	t := time.NewTicker(time.Second)
	defer t.Stop()

	for {
		select {
		case <-sn.s.stopCh:
			sn.flushPendingData(true)
			return
		case <-t.C:
			sn.flushPendingData(false)
		}
	}
}

func (sn *storageNode) flushPendingData(force bool) {
	sn.pendingDataMu.Lock()
	if !force && time.Since(sn.pendingDataLastFlush) < time.Second {
		// nothing to flush
		sn.pendingDataMu.Unlock()
		return
	}

	pendingData, placement := sn.grabPendingDataForFlushLocked()
	sn.pendingDataMu.Unlock()

	sn.mustSendInsertRequest(pendingData, placement)
}

func (sn *storageNode) debugFlush() {
	// Send pending samples to sn.
	sn.flushPendingData(true)

	// Instruct sn to convert the received samples into searchable parts.
	if err := sn.doRequest("/internal/rpc/force_flush", url.Values{}, nil); err != nil {
		logger.Errorf("cannot convert pending samples into searchable parts: %s", err)
	}
}

func (sn *storageNode) addRow(placement string, r *logstorage.InsertRow) {
	bb := bbPool.Get()
	b := bb.B

	b = r.Marshal(b)

	if len(b) > maxInsertBlockSize {
		logger.Warnf("skipping too long log entry, since its length exceeds %d bytes; the actual log entry length is %d bytes; log entry contents: %s", maxInsertBlockSize, len(b), b)
		bbPool.Put(bb)
		return
	}

	var pendingData *bytesutil.ByteBuffer
	var pendingDataPlacement string
	sn.pendingDataMu.Lock()
	if sn.pendingData.Len() > 0 && (sn.pendingData.Len()+len(b) > maxInsertBlockSize || sn.pendingDataPlacement != placement) {
		pendingData, pendingDataPlacement = sn.grabPendingDataForFlushLocked()
	}
	sn.pendingData.MustWrite(b)
	sn.pendingDataPlacement = placement
	sn.pendingDataMu.Unlock()

	bb.B = b
	bbPool.Put(bb)

	if pendingData != nil {
		sn.mustSendInsertRequest(pendingData, pendingDataPlacement)
	}
}

var bbPool bytesutil.ByteBufferPool

var sendQueueFull = metrics.NewCounter(`vl_insert_remote_send_queue_full_total`)

func (sn *storageNode) grabPendingDataForFlushLocked() (*bytesutil.ByteBuffer, string) {
	sn.pendingDataLastFlush = time.Now()
	pendingData := sn.pendingData
	placement := sn.pendingDataPlacement

	select {
	case sn.pendingData = <-sn.s.pendingDataBuffers:
	default:
		// Slow path - all the buffers are being sent to storage nodes. Wait until one of them is returned.
		sendQueueFull.Inc()
		sn.pendingData = <-sn.s.pendingDataBuffers
	}

	return pendingData, placement
}

func (sn *storageNode) mustSendInsertRequest(pendingData *bytesutil.ByteBuffer, placement string) {
	defer func() {
		pendingData.Reset()
		sn.s.pendingDataBuffers <- pendingData
	}()

	err := sn.sendInsertRequest(pendingData, placement, sn.placementElement)
	if err == nil {
		return
	}

	if !errors.Is(err, errTemporarilyDisabled) && !errors.Is(err, errConcurrencyLimitReached) {
		logger.Warnf("%s; re-routing the data block to the remaining nodes", err)
	}
	for !sn.s.sendInsertRequestToAnyNode(pendingData, placement, sn) {
		logger.Errorf("cannot send pending data to storage nodes, since all of them are unavailable or overloaded; re-trying to send the data in a second")

		t := timerpool.Get(time.Second)
		select {
		case <-sn.s.sendCtx.Done():
			timerpool.Put(t)
			logger.Errorf("dropping %d bytes of data, since all storage nodes are unavailable or overloaded", pendingData.Len())
			return
		case <-t.C:
			timerpool.Put(t)
		}
	}
}

// sendInsertRequest sends pendingData to sn with placementElement of the storage node, which pendingData was sent to originally.
func (sn *storageNode) sendInsertRequest(pendingData *bytesutil.ByteBuffer, placement, placementElement string) error {
	dataLen := pendingData.Len()
	if dataLen == 0 {
		// Nothing to send.
		return nil
	}

	if sn.disabledUntil.Load() > fasttime.UnixTimestamp() {
		sn.sendErrors.Inc()
		return errTemporarilyDisabled
	}

	select {
	case sn.concurrencyCh <- struct{}{}:
	default:
		sn.concurrencyLimitReached.Inc()
		return errConcurrencyLimitReached
	}
	defer func() {
		<-sn.concurrencyCh
	}()

	var body io.Reader
	if !sn.s.disableCompression {
		bb := zstdBufPool.Get()
		defer zstdBufPool.Put(bb)

		bb.B = zstd.CompressLevel(bb.B[:0], pendingData.B, 1)
		body = bb.NewReader()
	} else {
		body = pendingData.NewReader()
	}

	args := url.Values{}
	args.Set("placement", logstorage.AppendPlacementElement(placement, placementElement))
	if err := sn.doRequest("/internal/rpc/insert", args, body); err != nil {
		return fmt.Errorf("cannot send data block with the length %d: %w", pendingData.Len(), err)
	}

	return nil
}

func (sn *storageNode) doRequest(path string, args url.Values, body io.Reader) error {
	// All the internal endpoints require the POST method.
	method := "POST"

	reqURL := sn.getRequestURL(path, args)
	req, err := http.NewRequestWithContext(sn.s.sendCtx, method, reqURL, body)
	if err != nil {
		return fmt.Errorf("cannot create http %s request for %s: %w", method, reqURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/octet-stream")
		if !sn.s.disableCompression {
			req.Header.Set("Content-Encoding", "zstd")
		}
	}
	if err := sn.ac.SetHeaders(req, true); err != nil {
		sn.sendErrors.Inc()
		return fmt.Errorf("cannot set auth headers for %s: %w", reqURL, err)
	}

	resp, err := sn.c.Do(req)
	if err != nil {
		sn.setDisableTemporarily()
		return fmt.Errorf("cannot send http request to %s: %w", reqURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 == 2 {
		sn.isReachable.Store(true)
		return nil
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		respBody = fmt.Appendf(nil, "%s", err)
	}

	sn.setDisableTemporarily()

	return fmt.Errorf("unexpected response status code for request to %s: %d; want 2xx; response body: %q", reqURL, resp.StatusCode, respBody)
}

func (sn *storageNode) getRequestURL(path string, args url.Values) string {
	args.Set("version", ProtocolVersion)
	return fmt.Sprintf("%s://%s%s?%s", sn.scheme, sn.addr, path, args.Encode())
}

func (sn *storageNode) setDisableTemporarily() {
	// Disable sending data to this sn for 10 seconds.
	sn.disabledUntil.Store(fasttime.UnixTimestamp() + 10)

	sn.sendErrors.Inc()
	sn.isReachable.Store(false)
}

var zstdBufPool bytesutil.ByteBufferPool

// NewStorage returns new Storage for the given addrs with the given authCfgs.
//
// The concurrency limits the number of concurrent insert requests sent to every addr.
//
// If disableCompression is set, then the data is sent uncompressed to the remote storage.
//
// Call MustStop on the returned storage when it is no longer needed.
func NewStorage(addrs []string, authCfgs []*promauth.Config, isTLSs []bool, concurrency int, disableCompression bool, drainTimeout time.Duration) *Storage {
	pendingDataBuffers := make(chan *bytesutil.ByteBuffer, concurrency*len(addrs))
	for range cap(pendingDataBuffers) {
		pendingDataBuffers <- &bytesutil.ByteBuffer{}
	}

	s := &Storage{
		disableCompression: disableCompression,
		drainTimeout:       drainTimeout,
		pendingDataBuffers: pendingDataBuffers,
		stopCh:             make(chan struct{}),
	}
	s.sendCtx, s.sendCancel = context.WithCancel(context.Background())

	// vlinsert doesn't spread logs among storage nodes by some field. See streamRowsTracker.getNodeIdx.
	placementElements := logstorage.GetPlacementElements("", len(addrs))

	sns := make([]*storageNode, len(addrs))
	for i, addr := range addrs {
		sns[i] = newStorageNode(s, addr, authCfgs[i], isTLSs[i], concurrency)
		sns[i].placementElement = placementElements[i]
	}
	s.sns = sns

	// active streams tracker
	s.srt = newStreamRowsTracker(len(sns))
	_ = metrics.GetOrCreateGauge(`vl_insert_active_streams`, func() float64 {
		return float64(s.getActiveStreams())
	})

	return s
}

// getActiveStreams returns the number of log streams being tracked since the Storage start.
func (s *Storage) getActiveStreams() int {
	s.srt.mu.Lock()
	n := len(s.srt.rowsPerStream)
	s.srt.mu.Unlock()

	return n
}

// MustStop stops the s.
func (s *Storage) MustStop() {
	// Drain the buffered data to storage nodes on shutdown, bounded by drainTimeout so an
	// unresponsive storage node cannot block MustStop.
	t := time.AfterFunc(s.drainTimeout, func() {
		logger.Warnf("cannot drain the buffered data to -storageNode nodes within -insert.drainTimeout=%s on graceful shutdown; "+
			"the remaining buffered data is dropped; consider increasing -insert.drainTimeout", s.drainTimeout)
		s.sendCancel()
	})
	close(s.stopCh)
	s.wg.Wait()
	t.Stop()
	s.sendCancel()
	s.sns = nil
}

// DebugFlush flushes pending samples to s, so they become visible for querying.
func (s *Storage) DebugFlush() {
	var wg sync.WaitGroup
	for _, sn := range s.sns {
		wg.Go(sn.debugFlush)
	}
	wg.Wait()
}

// AddRow adds the given log row into s.
//
// placement describes how r was routed to the current node. See logstorage.AppendPlacementElement.
func (s *Storage) AddRow(placement string, streamHash uint64, r *logstorage.InsertRow) {
	idx := s.srt.getNodeIdx(streamHash)
	sn := s.sns[idx]
	sn.addRow(placement, r)
}

// sendInsertRequestToAnyNode controls the rerouting logic when snOrig storage node is unavailable or overloaded.
func (s *Storage) sendInsertRequestToAnyNode(pendingData *bytesutil.ByteBuffer, placement string, snOrig *storageNode) bool {
	// collect available storage node indexes
	availableIdx := make([]int, 0, len(s.sns))
	currentTime := fasttime.UnixTimestamp()
	for idx, sn := range s.sns {
		if sn.disabledUntil.Load() <= currentTime && len(sn.concurrencyCh) < cap(sn.concurrencyCh) {
			availableIdx = append(availableIdx, idx)
		}
	}

	// pick a random start position and reroute the data
	startIdx := int(fastrand.Uint32n(uint32(len(availableIdx))))
	for i := range availableIdx {
		idx := availableIdx[(startIdx+i)%len(availableIdx)]
		sn := s.sns[idx]
		err := sn.sendInsertRequest(pendingData, placement, snOrig.placementElement)
		if err == nil {
			return true
		}
		if !errors.Is(err, errTemporarilyDisabled) && !errors.Is(err, errConcurrencyLimitReached) {
			logger.Warnf("cannot send pending data to the storage node %q: %s; trying to send it to another storage node", sn.addr, err)
		}
	}
	return false
}

var errTemporarilyDisabled = fmt.Errorf("writing to the node is temporarily disabled")

var errConcurrencyLimitReached = fmt.Errorf("the node has too many in-flight insert requests")

type streamRowsTracker struct {
	mu sync.Mutex

	nodesCount    int64
	rowsPerStream map[uint64]uint64
}

func newStreamRowsTracker(nodesCount int) *streamRowsTracker {
	return &streamRowsTracker{
		nodesCount:    int64(nodesCount),
		rowsPerStream: make(map[uint64]uint64),
	}
}

func (srt *streamRowsTracker) getNodeIdx(streamHash uint64) uint64 {
	if srt.nodesCount == 1 {
		// Fast path for a single node.
		return 0
	}

	srt.mu.Lock()
	defer srt.mu.Unlock()

	streamRows := srt.rowsPerStream[streamHash] + 1
	srt.rowsPerStream[streamHash] = streamRows

	if streamRows <= 1000 {
		// Write the initial rows for the stream to a single storage node for better locality.
		// This should work great for log streams containing small number of logs, since will be distributed
		// evenly among available storage nodes because they have different streamHash.
		return streamHash % uint64(srt.nodesCount)
	}

	// The log stream contains more than 1000 rows. Distribute them among storage nodes at random
	// in order to improve query performance over this stream (the data for the log stream
	// can be processed in parallel on all the storage nodes).
	//
	// The random distribution is preferred over round-robin distribution in order to avoid possible
	// dependency between the order of the ingested logs and the number of storage nodes,
	// which may lead to non-uniform distribution of logs among storage nodes.
	return uint64(fastrand.Uint32n(uint32(srt.nodesCount)))
}
