package engine

import (
	"context"
	"fmt"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testPool() *flights { return &flights{active: map[cid.Cid]*flight{}, obs: newObservations()} }
func TestReservedPrioritySlots(t *testing.T) {
	p := testPool()
	release := make(chan struct{})
	defer close(release)
	run := func(*flight) { <-release }
	for i, step := range []struct{ origin, want string }{
		{"background", "start"}, {"background", "busy"}, {"speculative", "start"}, {"speculative", "busy"},
		{"early", "start"}, {"warm", "start"}, {"warm", "start"}, {"warm", "start"}, {"warm", "start"}, {"warm", "start"}, {"warm", "busy"},
		{"demand", "start"}, {"demand", "start"}, {"demand", "busy"},
	} {
		if _, got := p.launch(dag.NewRawNode([]byte{byte(i)}).Cid(), step.origin, false, run); got != step.want {
			t.Fatalf("step %d got %s", i, got)
		}
	}
}
func TestEarlyImageCanInheritDemandPriority(t *testing.T) {
	p := testPool()
	release := make(chan struct{})
	defer close(release)
	run := func(*flight) { <-release }
	for i := range 8 {
		if _, state := p.launch(dag.NewRawNode([]byte{byte(i)}).Cid(), "demand", false, run); state != "start" {
			t.Fatalf("demand setup %d got %s", i, state)
		}
	}
	confirmedKey := dag.NewRawNode([]byte("confirmed-full")).Cid()
	if _, state := p.launchPriority(confirmedKey, "early", confirmed, false, run); state != "busy" {
		t.Fatalf("confirmed early should remain below reserved demand slots, got %s", state)
	}
	key := dag.NewRawNode([]byte("critical-image")).Cid()
	f, state := p.launchPriority(key, "early", demandPriority, false, run)
	if state != "start" {
		t.Fatalf("demand-priority early image got %s", state)
	}
	if f.origin != "early" || p.current(f) != demandPriority {
		t.Fatalf("origin/priority = %s/%s", f.origin, p.current(f))
	}
}

func TestPromotionAndCancellation(t *testing.T) {
	p := testPool()
	key := dag.NewRawNode([]byte("shared")).Cid()
	var calls atomic.Int32
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	defer release()
	started := make(chan struct{})
	run := func(f *flight) {
		calls.Add(1)
		close(started)
		<-gate
		f.count = 1
	}
	handler := p.tasks(func(spec downloadSpec) func(*flight) {
		if spec.CID != key || spec.Limit != 1<<20 || !spec.Metadata || spec.ReadGateway || !spec.Pin {
			t.Error("unexpected task parameters")
		}
		return run
	}, maxBytes)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request := httptest.NewRequestWithContext(ctx, "POST", "/v1/tasks", strings.NewReader(fmt.Sprintf(`{"cid":%q,"kind":"metadata","source":"ipni","priority":"speculative"}`, key.String())))
	returned := make(chan struct{})
	go func() { defer close(returned); handler(httptest.NewRecorder(), request) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("not admitted")
	}
	cancel()
	<-returned
	f, s := p.start(key, false, false, run)
	if s != "join_speculative" || p.current(f) != confirmed {
		t.Fatal(s)
	}
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			other, state := p.start(key, true, true, run)
			if f != other || state != "join_speculative" {
				t.Error("not joined")
			}
		})
	}
	wg.Wait()
	p.launch(key, "background", false, run)
	if p.current(f) != demandPriority || calls.Load() != 1 {
		t.Fatal("duplicate or demotion")
	}
	release()
	<-f.done
	w := httptest.NewRecorder()
	p.obs.handler.ServeHTTP(w, httptest.NewRequest("GET", "/v1/metrics", nil))
	s = w.Body.String()
	for _, want := range []string{`promotions_total{from="speculative",to="confirmed"} 1`, `promotions_total{from="confirmed",to="demand"} 1`, `active{priority="demand"} 0`, `tasks_total{priority="demand",result="join"} 64`} {
		if !strings.Contains(s, want) {
			t.Error(want)
		}
	}
	if strings.Contains(s, key.String()) {
		t.Error("cid leaked")
	}
}

func TestImageTaskUsesConfiguredPrefetchLimit(t *testing.T) {
	p := testPool()
	key := dag.NewRawNode([]byte("image-limit")).Cid()
	limit := 8 << 20
	run := func(f *flight) { f.count = 1 }
	handler := p.tasks(func(spec downloadSpec) func(*flight) {
		if spec.CID != key || spec.Limit != limit || spec.Metadata || !spec.ReadGateway || !spec.Pin {
			t.Error("unexpected image task parameters")
		}
		return run
	}, limit)
	w := httptest.NewRecorder()
	handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(fmt.Sprintf(`{"cid":%q,"kind":"image","source":"ipni","priority":"speculative"}`, key.String()))))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestUnknownTaskUsesImageLimitAndMetadataProbe(t *testing.T) {
	p := testPool()
	key := dag.NewRawNode([]byte("unknown-kind")).Cid()
	limit := 8 << 20
	run := func(f *flight) { f.count = 1 }
	handler := p.tasks(func(spec downloadSpec) func(*flight) {
		if spec.CID != key || spec.Limit != limit || !spec.Metadata || !spec.ReadGateway || !spec.Pin {
			t.Error("unexpected unknown task parameters")
		}
		return run
	}, limit)
	w := httptest.NewRecorder()
	handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(fmt.Sprintf(`{"cid":%q,"kind":"unknown","source":"ipni","priority":"speculative"}`, key.String()))))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestImageTaskReceiptAllowsUnixFSOverhead(t *testing.T) {
	key := dag.NodeWithData([]byte("root")).Cid()
	limit := 8 << 20
	for _, x := range []struct {
		name    string
		written int64
		want    int
	}{
		{"within_overhead", int64(limit + 65536), 200},
		{"over_overhead", int64(limit + 65537), 502},
	} {
		t.Run(x.name, func(t *testing.T) {
			p := testPool()
			handler := p.tasks(func(downloadSpec) func(*flight) {
				return func(f *flight) {
					f.count = 1
					f.bytes.Store(x.written)
				}
			}, limit)
			w := httptest.NewRecorder()
			handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(fmt.Sprintf(`{"cid":%q,"kind":"image","source":"ipni","priority":"speculative"}`, key.String()))))
			if w.Code != x.want {
				t.Fatal(w.Code)
			}
		})
	}
}

func TestTaskValidation(t *testing.T) {
	h, err := Handler(nil, "unix:///test/none.sock")
	if err != nil {
		t.Fatal(err)
	}
	id := dag.NewRawNode([]byte("invalid")).Cid().String()
	base := fmt.Sprintf(`{"cid":"%s","kind":"image","source":"ipni","priority":"speculative"`, id)
	for _, body := range []string{base + `,"api":"x"}`, base + `} {}`, strings.Replace(base, "speculative", "demand", 1) + "}", strings.Replace(base, "speculative", "confirmed", 1) + "}", base + strings.Repeat(" ", 2050) + "}", "{}"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}
func TestHedgeUsesElapsedPreheat(t *testing.T) {
	now := time.Now()
	d := 1500 * time.Millisecond
	for _, x := range []struct{ age, want time.Duration }{{0, d}, {time.Second, 500 * time.Millisecond}, {2 * time.Second, 0}} {
		f := &flight{origin: "speculative", started: now.Add(-x.age)}
		if got := remainingHedge(d, f, now); got != x.want {
			t.Fatal(got)
		}
		f.origin = "demand"
		if remainingHedge(d, f, now) != d {
			t.Fatal("fresh request shortened")
		}
	}
}
func TestPublicMetricsBoundary(t *testing.T) {
	private, public, err := Handlers(nil, "unix:///test/kubo.sock", "http://127.0.0.1:8080")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/metrics", "/v1/tasks", "/metrics/prometheus"} {
		w := httptest.NewRecorder()
		public.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != http.StatusNotFound {
			t.Fatal(path, w.Code)
		}
	}
	w := httptest.NewRecorder()
	private.ServeHTTP(w, httptest.NewRequest("GET", "/v1/metrics", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `gateway_duration_seconds_count{route="other"} 3`) {
		t.Fatal(w.Body.String())
	}
}

func TestJoinedFlightHedge(t *testing.T) {
	b := dag.NewRawNode([]byte("waiting"))
	for _, ready := range []bool{false, true} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
		f := &flight{origin: "speculative", started: time.Now().Add(-2 * time.Second), ready: make(chan struct{})}
		if ready {
			f.blocks = []blocks.Block{b}
			close(f.ready)
		}
		g, e := newGateway(up.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_speculative" })
		if e != nil {
			t.Fatal(e)
		}
		g.pinata = newFallback()
		g.pinata.host = "test.mypinata.cloud"
		g.pinata.reserve = func(context.Context) bool { return true }
		g.pinata.delay = 1500 * time.Millisecond
		g.obs = newObservations()
		var calls atomic.Int32
		g.pinata.client.Transport = transportFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("waiting"))}, nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		result := g.fetch(ctx, b.Cid())
		cancel()
		up.Close()
		if result.status != 200 || string(result.data) != "waiting" {
			t.Fatalf("failed hedge %+v", result)
		}
		if ready && (calls.Load() != 0 || result.winner != "bitswap") {
			t.Fatal("redundant hedge")
		}
		if !ready && (calls.Load() != 1 || result.winner != "pinata") {
			t.Fatal("missed hedge")
		}
		w := httptest.NewRecorder()
		g.obs.handler.ServeHTTP(w, httptest.NewRequest("GET", "/v1/metrics", nil))
		metrics := w.Body.String()
		if ready && strings.Contains(metrics, `fallback_triggered_total{peer="pinata"}`) {
			t.Fatal("counted redundant hedge")
		}
		if !ready && (!strings.Contains(metrics, `fallback_triggered_total{peer="pinata"} 1`) || !strings.Contains(metrics, `fallback_won_total{peer="pinata"} 1`)) {
			t.Fatal(metrics)
		}
	}
}
