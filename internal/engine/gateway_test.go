package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

func TestGatewayFile(t *testing.T) {
	a, b := dag.NewRawNode([]byte("abc")), dag.NewRawNode([]byte("de"))
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, n := range []uint64{3, 2, 3} {
		fs.AddBlockSize(n)
	}
	buf, e := fs.GetBytes()
	if e != nil {
		t.Fatal(e)
	}
	root := dag.NodeWithData(buf)
	for _, n := range []*dag.RawNode{a, b, a} {
		if e = root.AddNodeLink("", n); e != nil {
			t.Fatal(e)
		}
	}
	if v, e := fileBytes(root.Cid(), []blocks.Block{root, b, a}); e != nil || string(v) != "abcdeabc" {
		t.Fatal(e, string(v))
	}
	if _, e := fileBytes(root.Cid(), []blocks.Block{root, b}); e == nil {
		t.Fatal("incomplete DAG")
	}
}
func TestGatewayReads(t *testing.T) {
	b := dag.NewRawNode([]byte("gateway-test"))
	path := "/ipfs/" + b.Cid().String()
	for _, test := range []struct {
		name   string
		status int
		fail   bool
		want   int
		winner string
	}{
		{"kubo", 200, true, 200, "kubo"}, {"fallback", 404, false, 200, "bitswap"}, {"both missing", 404, true, 404, "none"}, {"stream error", 200, false, 200, "bitswap"},
	} {
		t.Run(test.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != path || r.Header.Get("Authorization") != "" {
					t.Error("forwarded unrelated input")
				}
				w.Header().Set("Trailer", "X-Stream-Error")
				w.WriteHeader(test.status)
				w.Write(b.RawData())
				if test.name == "stream error" {
					w.Header().Set("X-Stream-Error", "truncated")
				}
			}))
			defer up.Close()
			p := &flights{active: make(map[cid.Cid]*flight)}
			h, e := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) {
				return p.start(c, true, hot, func(f *flight) {
					if test.fail {
						f.err = errors.New("missing")
					} else {
						f.blocks = []blocks.Block{b}
					}
				})
			})
			if e != nil {
				t.Fatal(e)
			}
			for _, method := range []string{"GET", "HEAD"} {
				r := httptest.NewRequest(method, path, nil)
				r.Header.Set("Authorization", "ignored")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != test.want || w.Header().Get("X-Accelerator-Winner") != test.winner {
					t.Fatalf("%d %v", w.Code, w.Header())
				}
				if w.Code == 200 && method == "GET" && w.Body.String() != "gateway-test" {
					t.Error("corrupt result")
				}
				if method == "HEAD" && w.Code == 200 && w.Body.Len() != 0 {
					t.Error("HEAD body")
				}
			}
		})
	}
}
func TestGatewayJoin(t *testing.T) {
	b := dag.NewRawNode([]byte("shared"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	p := &flights{active: make(map[cid.Cid]*flight)}
	release := make(chan struct{})
	p.start(b.Cid(), false, false, func(f *flight) { <-release; f.blocks = []blocks.Block{b} })
	var launches atomic.Int32
	joined := make(chan struct{}, 2)
	h, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) {
		f, state := p.start(c, true, hot, func(f *flight) { launches.Add(1) })
		joined <- struct{}{}
		return f, state
	})
	replies := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
			replies <- w
		}()
	}
	for range 1 {
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Fatal("not joined")
		}
	}
	deadline := time.Now().Add(time.Second)
	for {
		h.mu.Lock()
		j := h.active[b.Cid()]
		both := j != nil && j.readers == 2
		h.mu.Unlock()
		if both {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("second reader failed to join")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	for range 2 {
		w := <-replies
		if w.Body.String() != "shared" || w.Header().Get("X-Accelerator-Flight") != "join_warm" || launches.Load() != 0 {
			t.Fatal(w.Header())
		}
	}
}
func TestGatewayRetriesFailedJoinedFlight(t *testing.T) {
	b := dag.NewRawNode([]byte("retry-after-join"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer up.Close()
	failed := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("prefetch limit")}
	close(failed.ready)
	close(failed.done)
	launched := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), blocks: []blocks.Block{b}}
	close(launched.ready)
	close(launched.done)
	var joins []bool
	g, err := newGateway(up.URL, func(_ cid.Cid, joinOnly bool) (*flight, string) {
		joins = append(joins, joinOnly)
		if joinOnly {
			return failed, "join_early"
		}
		return launched, "start"
	})
	if err != nil {
		t.Fatal(err)
	}
	result := g.fetch(t.Context(), b.Cid())
	if result.status != 200 || string(result.data) != "retry-after-join" || result.winner != "bitswap" {
		t.Fatalf("%+v", result)
	}
	if len(joins) != 2 || !joins[0] || joins[1] {
		t.Fatalf("join sequence %#v", joins)
	}
}

func TestGatewayRetryDoesNotDelayImmediateFallback(t *testing.T) {
	b := dag.NewRawNode([]byte("fallback-before-retry"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer up.Close()
	fbServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(b.RawData()) }))
	defer fbServer.Close()
	failed := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("prefetch limit")}
	close(failed.ready)
	close(failed.done)
	retryFlight := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{})}
	g, err := newGateway(up.URL, func(_ cid.Cid, joinOnly bool) (*flight, string) {
		if joinOnly {
			return failed, "join_early"
		}
		return retryFlight, "start"
	})
	if err != nil {
		t.Fatal(err)
	}
	fb := newFallback()
	fb.delay = 1500 * time.Millisecond
	fb.host = strings.TrimPrefix(fbServer.URL, "https://")
	fb.reserve = func(context.Context) bool { return true }
	fb.client = fbServer.Client()
	g.fallback = fb
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	result := g.fetch(ctx, b.Cid())
	if result.status != 200 || result.winner != "filebase" || string(result.data) != "fallback-before-retry" {
		t.Fatalf("%+v", result)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("fallback waited for direct retry or timer: %v", elapsed)
	}
}

func TestGatewayRetryDoesNotDelayInlineUnixFSFallback(t *testing.T) {
	body := []byte("inline-unixfs")
	root := dag.NodeWithData(unixfs.FilePBData(body, uint64(len(body))))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer up.Close()
	failed := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("prefetch limit")}
	close(failed.ready)
	close(failed.done)
	retryFlight := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{})}
	g, err := newGateway(up.URL, func(_ cid.Cid, joinOnly bool) (*flight, string) {
		if joinOnly {
			return failed, "join_early"
		}
		return retryFlight, "start"
	})
	if err != nil {
		t.Fatal(err)
	}
	fb := newFallback()
	fb.delay = 1500 * time.Millisecond
	fb.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(root.RawData())), Header: make(http.Header)}, nil
	})
	g.fallback = fb
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	result := g.fetch(ctx, root.Cid())
	if result.status != 200 || result.winner != "filebase" || string(result.data) != "inline-unixfs" {
		t.Fatalf("%+v", result)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("inline UnixFS fallback waited: %v", elapsed)
	}
}

func TestGatewayRetryPreservesDagLeafFallback(t *testing.T) {
	a, b := dag.NewRawNode([]byte("abc")), dag.NewRawNode([]byte("de"))
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, size := range []uint64{3, 2, 3} {
		fs.AddBlockSize(size)
	}
	encoded, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(encoded)
	for _, n := range []*dag.RawNode{a, b, a} {
		if err = root.AddNodeLink("", n); err != nil {
			t.Fatal(err)
		}
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer up.Close()
	failed := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("prefetch limit")}
	close(failed.ready)
	close(failed.done)
	retryFlight := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{})}
	g, err := newGateway(up.URL, func(_ cid.Cid, joinOnly bool) (*flight, string) {
		if joinOnly {
			return failed, "join_early"
		}
		return retryFlight, "start"
	})
	if err != nil {
		t.Fatal(err)
	}
	fb := newFallback()
	fb.delay = 1500 * time.Millisecond
	fb.leaf = true
	var paths atomic.Value
	paths.Store([]string{})
	fb.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		got := append(paths.Load().([]string), req.URL.Path)
		paths.Store(got)
		if req.URL.Path != "/ipfs/"+a.Cid().String() {
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}, nil
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(a.RawData())), Header: make(http.Header)}, nil
	})
	g.fallback = fb
	rootData := root.RawData()
	rootCID := root.Cid()
	go func() {
		time.Sleep(20 * time.Millisecond)
		retryFlight.noteBlock(root)
		retryFlight.noteBlock(b)
		retryFlight.bytes.Add(int64(len(rootData) + len(b.RawData())))
		retryFlight.err = errors.New("missing leaf")
		close(retryFlight.ready)
		close(retryFlight.done)
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result := g.fetch(ctx, rootCID)
	if result.status != 200 || result.winner != "filebase" || string(result.data) != "abcdeabc" {
		t.Fatalf("%+v", result)
	}
	got := paths.Load().([]string)
	want := []string{"/ipfs/" + rootCID.String(), "/ipfs/" + a.Cid().String()}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("fallback paths %#v", got)
	}
}

func TestGatewayRetryWithoutFallbackDoesNotPanic(t *testing.T) {
	b := dag.NewRawNode([]byte("without-fallback"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer up.Close()
	failed := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("prefetch limit")}
	close(failed.ready)
	close(failed.done)
	retryFlight := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("missing")}
	close(retryFlight.ready)
	close(retryFlight.done)
	g, err := newGateway(up.URL, func(_ cid.Cid, joinOnly bool) (*flight, string) {
		if joinOnly {
			return failed, "join_early"
		}
		return retryFlight, "start"
	})
	if err != nil {
		t.Fatal(err)
	}
	result := g.fetch(t.Context(), b.Cid())
	if result.status != 404 {
		t.Fatalf("%+v", result)
	}
}

func TestGatewayRetryPreservesWholeFileFallback(t *testing.T) {
	a, b := dag.NewRawNode([]byte("abc")), dag.NewRawNode([]byte("de"))
	fs := unixfs.NewFSNode(unixfs.TFile)
	for _, size := range []uint64{3, 2, 3} {
		fs.AddBlockSize(size)
	}
	encoded, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(encoded)
	for _, n := range []*dag.RawNode{a, b, a} {
		if err = root.AddNodeLink("", n); err != nil {
			t.Fatal(err)
		}
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer up.Close()
	failed := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{}), err: errors.New("prefetch limit")}
	close(failed.ready)
	close(failed.done)
	retryFlight := &flight{started: time.Now(), ready: make(chan struct{}), done: make(chan struct{})}
	g, err := newGateway(up.URL, func(_ cid.Cid, joinOnly bool) (*flight, string) {
		if joinOnly {
			return failed, "join_early"
		}
		return retryFlight, "start"
	})
	if err != nil {
		t.Fatal(err)
	}
	fb := newFallback()
	fb.delay = 1500 * time.Millisecond
	fb.whole = true
	fb.wholeLimit = g.limit
	var mu sync.Mutex
	queries := []string{}
	fb.client.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		queries = append(queries, req.URL.RawQuery)
		count := len(queries)
		mu.Unlock()
		if count == 1 {
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}, nil
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader([]byte("abcdeabc"))), Header: make(http.Header)}, nil
	})
	g.fallback = fb
	rootData := root.RawData()
	rootCID := root.Cid()
	go func() {
		time.Sleep(20 * time.Millisecond)
		retryFlight.noteBlock(root)
		retryFlight.bytes.Add(int64(len(rootData)))
		retryFlight.err = errors.New("missing leaves")
		close(retryFlight.ready)
		close(retryFlight.done)
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result := g.fetch(ctx, rootCID)
	if result.status != 200 || result.winner != "filebase" || string(result.data) != "abcdeabc" {
		t.Fatalf("%+v", result)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queries) != 2 || queries[0] != "format=raw" || queries[1] != "" {
		t.Fatalf("fallback queries %#v", queries)
	}
}

func TestGatewayDeadlineConfig(t *testing.T) {
	for _, value := range []string{"499", "10001", "bad", "1_000"} {
		t.Setenv("GATEWAY_READ_DEADLINE_MS", value)
		if _, err := newGateway("http://127.0.0.1:8080", nil); err == nil {
			t.Fatalf("accepted deadline %q", value)
		}
	}
	t.Setenv("GATEWAY_READ_DEADLINE_MS", "700")
	b := dag.NewRawNode([]byte("deadline"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(b.RawData()) }))
	defer up.Close()
	g, err := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	if err != nil {
		t.Fatal(err)
	}
	if g.deadline != 700*time.Millisecond {
		t.Fatal(g.deadline)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
	if w.Code != 200 || w.Header().Get("X-Accelerator-Deadline-Ms") != "700" {
		t.Fatal(w.Code, w.Header())
	}
}

func TestGatewayDeadline504Metric(t *testing.T) {
	b := dag.NewRawNode([]byte("deadline-504"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer up.Close()
	g, err := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	if err != nil {
		t.Fatal(err)
	}
	g.deadline = 20 * time.Millisecond
	g.obs = newObservations()
	started := time.Now()
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
	if w.Code != 504 || time.Since(started) > 500*time.Millisecond {
		t.Fatal(w.Code, time.Since(started))
	}
	recorder := httptest.NewRecorder()
	g.obs.handler.ServeHTTP(recorder, httptest.NewRequest("GET", "/v1/metrics", nil))
	if !strings.Contains(recorder.Body.String(), `deadline_504_total{direct="busy",fallback="false",flight="busy",pinata="false"} 1`) {
		t.Fatal(recorder.Body.String())
	}
}

func TestWarmJoinMetricsAndLead(t *testing.T) {
	for _, initiallyReady := range []bool{true, false} {
		b := dag.NewRawNode([]byte("warm-lead"))
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
		f := &flight{origin: "warm", started: time.Now(), ready: make(chan struct{})}
		if initiallyReady {
			f.blocks = []blocks.Block{b}
			f.readyAt.Store(time.Now().Add(-40 * time.Millisecond).UnixNano())
			close(f.ready)
		} else {
			go func() {
				time.Sleep(20 * time.Millisecond)
				f.blocks = []blocks.Block{b}
				f.readyAt.Store(time.Now().UnixNano())
				close(f.ready)
			}()
		}
		g, err := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_warm" })
		if err != nil {
			t.Fatal(err)
		}
		g.obs = newObservations()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		result := g.fetch(ctx, b.Cid())
		cancel()
		up.Close()
		if result.status != 200 || result.winner != "bitswap" || !result.warmLeadSet {
			t.Fatalf("%+v", result)
		}
		if initiallyReady != (result.warmLeadMS > 0) {
			t.Fatalf("ready=%v lead=%d", initiallyReady, result.warmLeadMS)
		}
		w := httptest.NewRecorder()
		g.obs.handler.ServeHTTP(w, httptest.NewRequest("GET", "/v1/metrics", nil))
		readiness := "pending"
		if initiallyReady {
			readiness = "ready"
		}
		if !strings.Contains(w.Body.String(), `warm_joins_total{readiness="`+readiness+`",state="join_warm"} 1`) {
			t.Fatal(w.Body.String())
		}
	}
}

func TestGatewayReadQueueMetrics(t *testing.T) {
	b := dag.NewRawNode([]byte("queued"))
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(b.RawData()) }))
	defer up.Close()
	g, err := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return nil, "busy" })
	if err != nil {
		t.Fatal(err)
	}
	g.obs = newObservations()
	for len(g.slots) < cap(g.slots) {
		g.slots <- struct{}{}
	}
	replies := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
		replies <- w
	}()
	time.Sleep(20 * time.Millisecond)
	<-g.slots
	w := <-replies
	if w.Code != 200 || w.Header().Get("X-Accelerator-Deadline-Ms") != "5000" {
		t.Fatal(w.Code, w.Header())
	}
	recorder := httptest.NewRecorder()
	g.obs.handler.ServeHTTP(recorder, httptest.NewRequest("GET", "/v1/metrics", nil))
	metrics := recorder.Body.String()
	for _, want := range []string{`gateway_read_admissions_total{result="start"} 1`, `gateway_read_queue_seconds_count{outcome="queued"} 1`} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("missing %s in %s", want, metrics)
		}
	}
}

func TestGatewayBoundary(t *testing.T) {
	if _, e := newGateway("https://example.org", nil); e == nil {
		t.Fatal("accepted remote")
	}
	h, _ := newGateway("http://127.0.0.1:8080", nil)
	c := dag.NewRawNode([]byte("test")).Cid().String()
	for _, p := range []string{"/v1/peers", "/api/v0/id", "/ipfs/" + c + "/path", "/ipfs/" + c + "?format=car", "/ipfs/no"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		if w.Code < 400 {
			t.Fatal(p)
		}
	}
}

func TestRangeAndBadRaw(t *testing.T) {
	b := dag.NewRawNode([]byte("verified"))
	for _, corrupt := range []bool{false, true} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if corrupt {
				w.Write([]byte("wrong"))
				return
			}
			w.Write(b.RawData())
		}))
		h, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) { return nil, "busy" })
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil)
		req.Header.Set("Range", "bytes=1-3")
		h.ServeHTTP(w, req)
		up.Close()
		if corrupt && w.Code != 502 {
			t.Fatal("bad raw response accepted")
		}
		if !corrupt && (w.Code != 206 || w.Body.String() != "eri") {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestGatewayFailedPeerDoesNotAbortKubo(t *testing.T) {
	b := dag.NewRawNode([]byte("native after miss"))
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.Write(b.RawData())
	}))
	defer up.Close()
	h, _ := newGateway(up.URL, func(c cid.Cid, hot bool) (*flight, string) {
		if hot {
			return nil, "local_root"
		}
		f := &flight{started: time.Now(), done: make(chan struct{}), err: errors.New("miss")}
		close(f.done)
		close(release)
		return f, "start"
	})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
	if w.Code != 200 || w.Header().Get("X-Accelerator-Winner") != "kubo" {
		t.Fatal(w.Code)
	}
}

func TestGatewayLargeDAG(t *testing.T) {
	fs := unixfs.NewFSNode(unixfs.TFile)
	var leaves []*dag.RawNode
	for i := 0; i < 64; i++ {
		data := make([]byte, 256<<10)
		data[0] = byte(i)
		leaves = append(leaves, dag.NewRawNode(data))
		fs.AddBlockSize(uint64(len(data)))
	}
	raw, e := fs.GetBytes()
	if e != nil {
		t.Fatal(e)
	}
	root := dag.NodeWithData(raw)
	found := map[cid.Cid]blocks.Block{}
	for _, l := range leaves {
		if e := root.AddNodeLink("", l); e != nil {
			t.Fatal(e)
		}
		found[l.Cid()] = l
	}
	found[root.Cid()] = root
	if _, e := validate(root.Cid(), found); e == nil {
		t.Fatal("warm limit lost")
	}
	bs, e := validateLimit(root.Cid(), found, 16<<20)
	if e != nil {
		t.Fatal(e)
	}
	body, e := fileBytesLimit(root.Cid(), bs, 16<<20)
	if e != nil || len(body) != 16<<20 {
		t.Fatal(e, len(body))
	}
	for i := range leaves {
		if body[i<<18] != byte(i) {
			t.Fatal(i)
		}
	}
	if _, e := fileBytesLimit(root.Cid(), bs, (16<<20)-1); e == nil {
		t.Fatal("exceeded threshold")
	}
}
