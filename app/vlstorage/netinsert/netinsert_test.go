package netinsert

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promauth"
	"github.com/cespare/xxhash/v2"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestStorageDrainsPendingDataOnShutdown(t *testing.T) {
	var insertRequests atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/rpc/insert" {
			insertRequests.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	ac, err := (&promauth.Options{}).NewConfig()
	if err != nil {
		t.Fatalf("cannot create auth config: %s", err)
	}

	addr := strings.TrimPrefix(ts.URL, "http://")
	s := NewStorage([]string{addr}, []*promauth.Config{ac}, []bool{false}, 1, true, 5*time.Second)

	// Buffer a single small row. It stays pending (it doesn't reach maxInsertBlockSize),
	// so it is only sent by the final flush performed during shutdown.
	r := &logstorage.InsertRow{
		Timestamp: 1,
		Fields:    []logstorage.Field{{Name: "foo", Value: "bar"}},
	}
	s.AddRow("", 0, r)

	s.MustStop()

	if n := insertRequests.Load(); n == 0 {
		t.Fatalf("expected the buffered data to be drained to the storage node on shutdown; got no insert requests")
	}
}

func TestStorageDrainTimeoutOnUnresponsiveNode(t *testing.T) {
	block := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		<-block
	}))
	defer ts.Close()
	defer close(block)

	ac, err := (&promauth.Options{}).NewConfig()
	if err != nil {
		t.Fatalf("cannot create auth config: %s", err)
	}

	addr := strings.TrimPrefix(ts.URL, "http://")
	drainTimeout := 100 * time.Millisecond
	s := NewStorage([]string{addr}, []*promauth.Config{ac}, []bool{false}, 1, true, drainTimeout)
	s.AddRow("", 0, &logstorage.InsertRow{
		Timestamp: 1,
		Fields:    []logstorage.Field{{Name: "foo", Value: "bar"}},
	})

	done := make(chan struct{})
	go func() {
		s.MustStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("MustStop is blocked on the unresponsive storage node; it must return within drainTimeout=%s", drainTimeout)
	}
}

func TestStreamRowsTracker(t *testing.T) {
	f := func(rowsCount, streamsCount, nodesCount int) {
		t.Helper()

		// generate stream hashes
		streamHashes := make([]uint64, streamsCount)
		for i := range streamHashes {
			streamHashes[i] = xxhash.Sum64(fmt.Appendf(nil, "stream %d.", i))
		}

		srt := newStreamRowsTracker(nodesCount)

		rng := rand.New(rand.NewSource(0))
		rowsPerNode := make([]uint64, nodesCount)
		for range rowsCount {
			streamIdx := rng.Intn(streamsCount)
			h := streamHashes[streamIdx]
			nodeIdx := srt.getNodeIdx(h)
			rowsPerNode[nodeIdx]++
		}

		// Verify that rows are uniformly distributed among nodes.
		expectedRowsPerNode := float64(rowsCount) / float64(nodesCount)
		for nodeIdx, nodeRows := range rowsPerNode {
			if math.Abs(float64(nodeRows)-expectedRowsPerNode)/expectedRowsPerNode > 0.15 {
				t.Fatalf("non-uniform distribution of rows among nodes; node %d has %d rows, while it must have %v rows; rowsPerNode=%d",
					nodeIdx, nodeRows, expectedRowsPerNode, rowsPerNode)
			}
		}
	}

	rowsCount := 10000
	streamsCount := 9
	nodesCount := 2
	f(rowsCount, streamsCount, nodesCount)

	rowsCount = 10000
	streamsCount = 100
	nodesCount = 2
	f(rowsCount, streamsCount, nodesCount)

	rowsCount = 100000
	streamsCount = 1000
	nodesCount = 9
	f(rowsCount, streamsCount, nodesCount)
}

func TestStorageReroutesDataFromUnresponsiveNode(t *testing.T) {
	// The unresponsive node accepts the request, then blocks until the test releases it.
	releaseCh := make(chan struct{})
	reachedCh := make(chan struct{})
	unresponsive := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		reachedCh <- struct{}{}
		<-releaseCh
	}))
	defer unresponsive.Close()

	// The healthy node responds immediately and counts the received insert requests.
	var insertRequests atomic.Int64
	var placementsLock sync.Mutex
	var placements []string
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/rpc/insert" {
			insertRequests.Add(1)
			placementsLock.Lock()
			placements = append(placements, r.FormValue("placement"))
			placementsLock.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer healthy.Close()

	addrs := []string{unresponsive.Listener.Addr().String(), healthy.Listener.Addr().String()}
	authCfgs := make([]*promauth.Config, len(addrs))
	for i := range authCfgs {
		ac, err := (&promauth.Options{}).NewConfig()
		if err != nil {
			t.Fatalf("cannot create auth config: %s", err)
		}
		authCfgs[i] = ac
	}

	s := NewStorage(addrs, authCfgs, []bool{false, false}, 2, true, 5*time.Second)
	defer s.MustStop()

	data := &bytesutil.ByteBuffer{}
	data.MustWrite([]byte("log data block"))

	// Saturate the unresponsive node by filling all its in-flight slots with blocked sends.
	snUnresponsive := s.sns[0]
	var wg sync.WaitGroup
	defer func() {
		close(releaseCh)
		wg.Wait()
	}()
	for range cap(snUnresponsive.concurrencyCh) {
		wg.Go(func() {
			_ = snUnresponsive.sendInsertRequest(data, "h0", snUnresponsive.placementElement)
		})
		select {
		case <-reachedCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for the unresponsive node to become saturated")
		}
	}

	// A further request to the saturated node must be rejected, not block.
	limitReached := snUnresponsive.concurrencyLimitReached.Get()
	if err := snUnresponsive.sendInsertRequest(data, "h0", snUnresponsive.placementElement); !errors.Is(err, errConcurrencyLimitReached) {
		t.Fatalf("unexpected error when sending to the saturated node; got %v; want %v", err, errConcurrencyLimitReached)
	}
	if n := snUnresponsive.concurrencyLimitReached.Get(); n != limitReached+1 {
		t.Fatalf("unexpected number of concurrency limit hits; got %d; want %d", n, limitReached+1)
	}

	// The data must still reach the healthy node while the other node is unresponsive.
	if !s.sendInsertRequestToAnyNode(data, "h0", snUnresponsive) {
		t.Fatalf("cannot send data to any storage node while one node is unresponsive")
	}
	if n := insertRequests.Load(); n != 1 {
		t.Fatalf("unexpected number of insert requests received by the healthy node; got %d; want 1", n)
	}

	// The rerouted data keeps the placement element of its original node.
	if err := s.sns[1].sendInsertRequest(data, "h0", s.sns[1].placementElement); err != nil {
		t.Fatalf("cannot send data to the healthy node: %s", err)
	}
	if !s.sendInsertRequestToAnyNode(data, "h0", s.sns[1]) {
		t.Fatalf("cannot send data to the healthy node")
	}

	elements := logstorage.GetPlacementElements("", len(addrs))
	placementsExpected := []string{"h0," + elements[0], "h0," + elements[1], "h0," + elements[1]}
	if !reflect.DeepEqual(placements, placementsExpected) {
		t.Fatalf("unexpected placements\ngot\n%q\nwant\n%q", placements, placementsExpected)
	}
}

func TestStorageSendsLogsWithDifferentPlacementsSeparately(t *testing.T) {
	var placementsLock sync.Mutex
	var placements []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/rpc/insert" {
			placementsLock.Lock()
			placements = append(placements, r.FormValue("placement"))
			placementsLock.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	ac, err := (&promauth.Options{}).NewConfig()
	if err != nil {
		t.Fatalf("cannot create auth config: %s", err)
	}

	addrs := []string{strings.TrimPrefix(ts.URL, "http://")}
	s := NewStorage(addrs, []*promauth.Config{ac}, []bool{false}, 1, true, 5*time.Second)
	r := &logstorage.InsertRow{
		Timestamp: 1,
		Fields:    []logstorage.Field{{Name: "foo", Value: "bar"}},
	}
	s.AddRow("", 0, r)
	s.AddRow("", 0, r)
	s.AddRow("h0", 0, r)
	s.MustStop()

	elements := logstorage.GetPlacementElements("", len(addrs))
	placementsExpected := []string{elements[0], "h0," + elements[0]}
	if !reflect.DeepEqual(placements, placementsExpected) {
		t.Fatalf("unexpected placements\ngot\n%q\nwant\n%q", placements, placementsExpected)
	}
}
