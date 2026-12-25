package proxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"infermux/internal/config"
	"infermux/internal/metrics"
	"infermux/internal/pool"
	"infermux/internal/prefix"
	"infermux/internal/router"
)

// chunkReader yields predefined byte slices one Read call at a time.
type chunkReader struct {
	chunks      [][]byte
	idx         int
	eofWithLast bool
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.idx >= len(r.chunks) {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[r.idx])
	r.idx++
	if r.eofWithLast && r.idx == len(r.chunks) {
		return n, io.EOF
	}
	return n, nil
}

// recordingFlusher captures writes, flush count, and whether onFirstByte fired before flush #1.
type recordingFlusher struct {
	*httptest.ResponseRecorder
	flushes         int
	onFlushCallback func(flushNum int)
}

func (f *recordingFlusher) Flush() {
	f.flushes++
	if f.onFlushCallback != nil {
		f.onFlushCallback(f.flushes)
	}
}

func TestCopyStreamMultipleChunksAndFlush(t *testing.T) {
	src := &chunkReader{
		chunks: [][]byte{
			[]byte("data: {\"text\":\"tok0\"}\n\n"),
			[]byte("data: {\"text\":\"tok1\"}\n\n"),
			[]byte("data: [DONE]\n\n"),
		},
	}

	var firstByteCalls int
	var firstByteBeforeFirstFlush bool

	dst := &recordingFlusher{
		ResponseRecorder: httptest.NewRecorder(),
		onFlushCallback: func(flushNum int) {
			if flushNum == 1 && firstByteCalls == 1 {
				firstByteBeforeFirstFlush = true
			}
		},
	}

	err := CopyStream(context.Background(), dst, src, func() {
		firstByteCalls++
	})
	if err != nil {
		t.Fatalf("CopyStream returned error: %v", err)
	}

	wantBody := "data: {\"text\":\"tok0\"}\n\ndata: {\"text\":\"tok1\"}\n\ndata: [DONE]\n\n"
	if got := dst.Body.String(); got != wantBody {
		t.Errorf("body = %q, want %q", got, wantBody)
	}
	if firstByteCalls != 1 {
		t.Errorf("onFirstByte called %d times, want 1", firstByteCalls)
	}
	if !firstByteBeforeFirstFlush {
		t.Errorf("expected onFirstByte to be called before first Flush()")
	}
	if dst.flushes != 3 {
		t.Errorf("Flush() count = %d, want 3", dst.flushes)
	}
}

func TestCopyStreamHandlesDataWithEOF(t *testing.T) {
	src := &chunkReader{
		chunks:      [][]byte{[]byte("data: final\n\n")},
		eofWithLast: true,
	}
	dst := &recordingFlusher{ResponseRecorder: httptest.NewRecorder()}

	firstByteCalls := 0
	err := CopyStream(context.Background(), dst, src, func() {
		firstByteCalls++
	})
	if err != nil {
		t.Fatalf("CopyStream returned error: %v", err)
	}
	if got := dst.Body.String(); got != "data: final\n\n" {
		t.Errorf("body = %q, want %q", got, "data: final\n\n")
	}
	if firstByteCalls != 1 {
		t.Errorf("onFirstByte called %d times, want 1", firstByteCalls)
	}
	if dst.flushes != 1 {
		t.Errorf("Flush() count = %d, want 1", dst.flushes)
	}
}

func TestCopyStreamEmptyStream(t *testing.T) {
	src := strings.NewReader("")
	dst := &recordingFlusher{ResponseRecorder: httptest.NewRecorder()}

	called := false
	err := CopyStream(context.Background(), dst, src, func() {
		called = true
	})
	if err != nil {
		t.Fatalf("CopyStream on empty reader returned error: %v", err)
	}
	if called {
		t.Errorf("onFirstByte should not be called on empty stream")
	}
}

func TestCopyStreamContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	src := &chunkReader{
		chunks: [][]byte{[]byte("data: should-not-copy\n\n")},
	}
	dst := &recordingFlusher{ResponseRecorder: httptest.NewRecorder()}

	err := CopyStream(ctx, dst, src, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("CopyStream with cancelled ctx returned %v, want context.Canceled", err)
	}
	if dst.Body.Len() != 0 {
		t.Errorf("expected no bytes written after cancel, got %q", dst.Body.String())
	}
}

func TestProxyRoundRobinStreamingAndHeaders(t *testing.T) {
	newFakeWorker := func(workerID string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			fmt.Fprintf(w, "data: {\"worker\":%q,\"tok\":1}\n\n", workerID)
			flusher.Flush()
			fmt.Fprintf(w, "data: [DONE]\n\n")
			flusher.Flush()
		}))
	}

	w1 := newFakeWorker("worker-1")
	defer w1.Close()
	w2 := newFakeWorker("worker-2")
	defer w2.Close()

	p := pool.New(
		[]config.WorkerConfig{
			{ID: "worker-1", URL: w1.URL},
			{ID: "worker-2", URL: w2.URL},
		},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)
	m := metrics.New()
	m.InitWorkers([]string{"worker-1", "worker-2"})

	h := New(p, router.NewRoundRobin(), nil, 32, m, nil)
	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	wantWorkers := []string{"worker-1", "worker-2", "worker-1", "worker-2"}
	for i, wantID := range wantWorkers {
		body := []byte(`{"model":"mock","prompt":"hello","stream":true}`)
		resp, err := http.Post(routerSrv.URL+"/v1/completions", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("req %d failed: %v", i, err)
		}

		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			t.Fatalf("req %d status = %d, want 200", i, resp.StatusCode)
		}
		if got := resp.Header.Get(HeaderWorker); got != wantID {
			t.Errorf("req %d %s = %q, want %q", i, HeaderWorker, got, wantID)
		}
		if got := resp.Header.Get(HeaderStrategy); got != config.StrategyRoundRobin {
			t.Errorf("req %d %s = %q, want %q", i, HeaderStrategy, got, config.StrategyRoundRobin)
		}
		if got := resp.Header.Get(HeaderPrefixMatchRatio); got != "0.00" {
			t.Errorf("req %d %s = %q, want 0.00", i, HeaderPrefixMatchRatio, got)
		}

		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !strings.Contains(string(raw), wantID) || !strings.Contains(string(raw), "[DONE]") {
			t.Errorf("req %d unexpected body: %q", i, string(raw))
		}
	}

	for _, w := range p.Workers() {
		if got := w.Inflight(); got != 0 {
			t.Errorf("worker %q inflight = %d after completion, want 0", w.ID, got)
		}
	}
}

func TestProxyPrefixAwareStickyRoutingAndHeader(t *testing.T) {
	newFakeWorker := func(workerID string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			fmt.Fprintf(w, "data: {\"worker\":%q}\n\n", workerID)
			flusher.Flush()
			fmt.Fprintf(w, "data: [DONE]\n\n")
			flusher.Flush()
		}))
	}

	w1 := newFakeWorker("worker-1")
	defer w1.Close()
	w2 := newFakeWorker("worker-2")
	defer w2.Close()
	w3 := newFakeWorker("worker-3")
	defer w3.Close()

	p := pool.New(
		[]config.WorkerConfig{
			{ID: "worker-1", URL: w1.URL},
			{ID: "worker-2", URL: w2.URL},
			{ID: "worker-3", URL: w3.URL},
		},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)

	routingCfg := config.DefaultConfig().Routing
	idx := prefix.NewTree(routingCfg.PrefixMaxEntries, routingCfg.PrefixTTL)
	strat := router.NewPrefixAware(routingCfg, idx)

	m := metrics.New()
	m.InitWorkers([]string{"worker-1", "worker-2", "worker-3"})

	h := New(p, strat, idx, routingCfg.ChunkSizeBytes, m, nil)
	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	sharedSystem := strings.Repeat("S", 4096)

	// Request 1: cold cache -> ratio 0.00, selects some worker W.
	body1 := fmt.Sprintf(`{"model":"mock","prompt":"%s user question 1","stream":true}`, sharedSystem)
	resp1, err := http.Post(routerSrv.URL+"/v1/completions", "application/json", strings.NewReader(body1))
	if err != nil {
		t.Fatalf("req 1 failed: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	resp1.Body.Close()

	firstWorker := resp1.Header.Get(HeaderWorker)
	if firstWorker == "" {
		t.Fatal("req 1 missing X-Infermux-Worker header")
	}
	if got := resp1.Header.Get(HeaderPrefixMatchRatio); got != "0.00" {
		t.Errorf("req 1 %s = %q, want 0.00", HeaderPrefixMatchRatio, got)
	}
	if got := resp1.Header.Get(HeaderStrategy); got != config.StrategyPrefixAware {
		t.Errorf("req 1 %s = %q, want %q", HeaderStrategy, got, config.StrategyPrefixAware)
	}

	// Request 2: same 4 KB system prefix + different user ending -> must stick to firstWorker with high match ratio.
	body2 := fmt.Sprintf(`{"model":"mock","prompt":"%s user question 2","stream":true}`, sharedSystem)
	resp2, err := http.Post(routerSrv.URL+"/v1/completions", "application/json", strings.NewReader(body2))
	if err != nil {
		t.Fatalf("req 2 failed: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()

	if got := resp2.Header.Get(HeaderWorker); got != firstWorker {
		t.Fatalf("req 2 routed to %q, want same warm worker %q", got, firstWorker)
	}
	ratio, err := strconv.ParseFloat(resp2.Header.Get(HeaderPrefixMatchRatio), 64)
	if err != nil || ratio <= 0.70 {
		t.Fatalf("req 2 %s = %q (parsed=%v, err=%v), want > 0.70",
			HeaderPrefixMatchRatio, resp2.Header.Get(HeaderPrefixMatchRatio), ratio, err)
	}
}

func TestProxyClientDisconnectCancelsUpstreamAndDecrementsInflight(t *testing.T) {
	var upstreamCancelled atomic.Bool
	upstreamStarted := make(chan struct{})

	slowWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		_, _ = io.WriteString(w, "data: {\"tok\":0}\n\n")
		flusher.Flush()
		close(upstreamStarted)

		<-r.Context().Done()
		upstreamCancelled.Store(true)
	}))
	defer slowWorker.Close()

	p := pool.New(
		[]config.WorkerConfig{{ID: "worker-slow", URL: slowWorker.URL}},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)
	m := metrics.New()
	m.InitWorkers([]string{"worker-slow"})

	h := New(p, router.NewRoundRobin(), nil, 32, m, nil)
	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, routerSrv.URL+"/v1/completions",
		bytes.NewReader([]byte(`{"model":"mock","prompt":"slow","stream":true}`)))
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}

	// Read the first SSE line, then disconnect the client mid-stream.
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line, "tok") {
		resp.Body.Close()
		t.Fatalf("expected first SSE line, got %q (err=%v)", line, err)
	}

	<-upstreamStarted
	cancel()
	resp.Body.Close()

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if upstreamCancelled.Load() && p.Workers()[0].Inflight() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("after client disconnect: upstreamCancelled=%v, inflight=%d",
		upstreamCancelled.Load(), p.Workers()[0].Inflight())
}
