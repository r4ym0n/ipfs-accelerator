package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
)

func TestPinManagerDeduplicatesInFlight(t *testing.T) {
	key := dag.NewRawNode([]byte("pin-me")).Cid()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = fmt.Fprint(w, `{"Pins":[]}`)
	}))
	defer srv.Close()
	m := newPinManager(srv.Client(), srv.URL, nil)
	first := m.start(key, false)
	second := m.start(key, false)
	if first != second {
		t.Fatal("did not reuse in-flight pin")
	}
	deadline := time.Now().Add(time.Second)
	for first.running() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if ok, errText := first.result(); !ok || errText != "" {
		t.Fatal(ok, errText)
	}
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
	if state, pending := pinState(first); state != "ok" || pending {
		t.Fatal(state, pending)
	}
}

func TestPinManagerSuperviseRefreshesWaitingPin(t *testing.T) {
	key := dag.NewRawNode([]byte("pin-refresh")).Cid()
	var calls atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			<-release
		}
		_, _ = fmt.Fprint(w, `{"Pins":[]}`)
	}))
	defer srv.Close()
	defer close(release)
	m := newPinManager(srv.Client(), srv.URL, nil)
	first := m.start(key, false)
	m.supervise(key, first)
	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatal("no refresh pin started")
	}
}

func TestPinHandlerWaitsAndReports(t *testing.T) {
	key := dag.NewRawNode([]byte("pin-handler")).Cid()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"Pins":[]}`)
	}))
	defer srv.Close()
	m := newPinManager(srv.Client(), srv.URL, nil)
	recorder := httptest.NewRecorder()
	body := fmt.Sprintf(`{"cid":%q,"timeout_ms":1000}`, key.String())
	m.handler()(recorder, httptest.NewRequest("POST", "/v1/pin", strings.NewReader(body)))
	if recorder.Code != 200 || !strings.Contains(recorder.Body.String(), `"state":"ok"`) {
		t.Fatal(recorder.Code, recorder.Body.String())
	}
	recorder = httptest.NewRecorder()
	m.handler()(recorder, httptest.NewRequest("POST", "/v1/pin", strings.NewReader(`{"cid":"bad"}`)))
	if recorder.Code != 400 {
		t.Fatal(recorder.Code)
	}
}
