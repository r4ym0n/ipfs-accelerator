package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ipfs/go-cid"
)

const pinRPCTimeout = 60 * time.Second

type pinFlight struct {
	done     chan struct{}
	started  time.Time
	finished time.Time
	mu       sync.RWMutex
	ok       bool
	err      string
}

func (p *pinFlight) finish(err error) {
	p.mu.Lock()
	p.ok = err == nil
	if err != nil {
		p.err = err.Error()
	}
	p.finished = time.Now()
	p.mu.Unlock()
	close(p.done)
}

func (p *pinFlight) result() (bool, string) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.ok, p.err
}

func (p *pinFlight) running() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

func (p *pinFlight) successful() bool {
	select {
	case <-p.done:
		ok, _ := p.result()
		return ok
	default:
		return false
	}
}

// pinManager owns preheat pin intent inside the engine. It deduplicates calls
// across tasks/retries and refreshes a still-waiting pin after verified blocks
// have been written locally.
type pinManager struct {
	client *http.Client
	base   string
	obs    *observations
	mu     sync.Mutex
	active map[cid.Cid]*pinFlight
}

func newPinManager(client *http.Client, base string, obs *observations) *pinManager {
	return &pinManager{client: client, base: base, obs: obs, active: make(map[cid.Cid]*pinFlight)}
}

func (m *pinManager) current(c cid.Cid) *pinFlight {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active[c]
}

func (m *pinManager) event(name string) {
	if m.obs != nil {
		m.obs.pinEvents.WithLabelValues(name).Inc()
	}
}

func kuboPin(ctx context.Context, cl *http.Client, base string, c cid.Cid) error {
	q := url.Values{}
	q.Set("arg", c.String())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v0/pin/add?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	res, err := cl.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	if res.StatusCode != 200 || res.Trailer.Get("X-Stream-Error") != "" {
		detail := strings.TrimSpace(string(body))
		if len(detail) > 160 {
			detail = detail[:160]
		}
		if detail != "" {
			return fmt.Errorf("kubo pin status %d: %s", res.StatusCode, detail)
		}
		return fmt.Errorf("kubo pin status %d", res.StatusCode)
	}
	return nil
}

func (m *pinManager) pruneLocked(now time.Time) {
	if len(m.active) <= 5000 {
		return
	}
	for c, p := range m.active {
		if !p.running() && now.Sub(p.finished) > 10*time.Minute {
			delete(m.active, c)
		}
	}
	for len(m.active) > 5000 {
		var oldest cid.Cid
		var at time.Time
		for c, p := range m.active {
			if p.running() {
				continue
			}
			if oldest == cid.Undef || p.finished.Before(at) {
				oldest, at = c, p.finished
			}
		}
		if oldest == cid.Undef {
			return
		}
		delete(m.active, oldest)
	}
}

func (m *pinManager) start(c cid.Cid, force bool) *pinFlight {
	m.mu.Lock()
	cur := m.active[c]
	if cur != nil && cur.successful() {
		m.mu.Unlock()
		return cur
	}
	if cur != nil && !force && cur.running() {
		m.mu.Unlock()
		return cur
	}
	p := &pinFlight{done: make(chan struct{}), started: time.Now()}
	m.active[c] = p
	m.pruneLocked(time.Now())
	m.mu.Unlock()
	m.event("start")
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), pinRPCTimeout)
		defer cancel()
		err := kuboPin(ctx, m.client, m.base, c)
		p.finish(err)
		if err == nil {
			m.event("ok")
		} else {
			m.event("error")
		}
		attrs := []any{"cid", c.String(), "ok", err == nil, "elapsed_ms", time.Since(p.started).Milliseconds()}
		if err != nil {
			attrs = append(attrs, "error", err.Error())
		}
		writeLog.Info("pin_finished", attrs...)
	}()
	return p
}

func waitPin(p *pinFlight, timeout time.Duration) (ok, done bool) {
	if p == nil {
		return false, true
	}
	if timeout <= 0 {
		select {
		case <-p.done:
			ok, _ := p.result()
			return ok, true
		default:
			return false, false
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.done:
		ok, _ := p.result()
		return ok, true
	case <-timer.C:
		return false, false
	}
}

func (m *pinManager) supervise(c cid.Cid, first *pinFlight) {
	if first == nil {
		return
	}
	go func() {
		if ok, _ := waitPin(first, 100*time.Millisecond); ok {
			return
		}
		m.event("refresh")
		for attempt, delay := range []time.Duration{0, 500 * time.Millisecond, time.Second} {
			if delay > 0 {
				time.Sleep(delay)
			}
			refreshed := m.start(c, attempt == 0)
			if ok, _ := waitPin(refreshed, 2*time.Second); ok {
				return
			}
		}
		m.event("background_failed")
		writeLog.Info("pin_background_failed", "cid", c.String())
	}()
}

func pinState(p *pinFlight) (string, bool) {
	if p == nil {
		return "disabled", false
	}
	if !p.running() {
		ok, errText := p.result()
		if ok {
			return "ok", false
		}
		if errText == "" {
			errText = "unknown"
		}
		return "error", false
	}
	return "pending", true
}

type pinRequest struct {
	CID       string `json:"cid"`
	TimeoutMS int    `json:"timeout_ms,omitempty"`
}

func (m *pinManager) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req pinRequest
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || len(req.CID) > 128 || req.TimeoutMS < 0 || req.TimeoutMS > 60000 {
			http.Error(w, "invalid pin request", 400)
			return
		}
		c, err := cid.Decode(req.CID)
		if err != nil || !supported(c) {
			http.Error(w, "unsupported CID", 400)
			return
		}
		p := m.start(c, false)
		if req.TimeoutMS > 0 {
			waitPin(p, time.Duration(req.TimeoutMS)*time.Millisecond)
		}
		state, pending := pinState(p)
		_, errText := p.result()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"cid": req.CID, "state": state, "pin_pending": pending, "error": errText})
	}
}
