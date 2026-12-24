package pinning

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/ipfs/go-cid"
)

const pinRPCTimeout = 60 * time.Second

var writeLog = slog.New(slog.NewJSONHandler(os.Stdout, nil))

// Flight is one deduplicated Kubo pin lifecycle.
type Flight struct {
	done     chan struct{}
	started  time.Time
	finished time.Time
	mu       sync.RWMutex
	ok       bool
	err      string
}

func (p *Flight) finish(err error) {
	p.mu.Lock()
	p.ok = err == nil
	if err != nil {
		p.err = err.Error()
	}
	p.finished = time.Now()
	p.mu.Unlock()
	close(p.done)
}

func (p *Flight) result() (bool, string) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.ok, p.err
}

func (p *Flight) running() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

func (p *Flight) successful() bool {
	select {
	case <-p.done:
		ok, _ := p.result()
		return ok
	default:
		return false
	}
}

// Manager owns preheat pin intent inside the engine. It deduplicates calls
// across tasks/retries and refreshes a still-waiting pin after verified blocks
// have been written locally.
type Manager struct {
	client *http.Client
	base   string
	eventf func(string)
	mu     sync.Mutex
	active map[cid.Cid]*Flight
}

// NewManager creates a pin lifecycle owner. event is an optional metrics callback.
func NewManager(client *http.Client, base string, event func(string)) *Manager {
	return &Manager{client: client, base: base, eventf: event, active: make(map[cid.Cid]*Flight)}
}

// Current returns the latest pin lifecycle for c, if any.
func (m *Manager) Current(c cid.Cid) *Flight {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active[c]
}

func (m *Manager) event(name string) {
	if m.eventf != nil {
		m.eventf(name)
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

func (m *Manager) pruneLocked(now time.Time) {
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

// Start deduplicates and starts a Kubo pin. force refreshes an unsuccessful or stalled lifecycle.
func (m *Manager) Start(c cid.Cid, force bool) *Flight {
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
	p := &Flight{done: make(chan struct{}), started: time.Now()}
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

func wait(p *Flight, timeout time.Duration) (ok, done bool) {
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

// Supervise refreshes a pin that remains pending after verified blocks were written.
func (m *Manager) Supervise(c cid.Cid, first *Flight) {
	if first == nil {
		return
	}
	go func() {
		if ok, _ := wait(first, 100*time.Millisecond); ok {
			return
		}
		m.event("refresh")
		for attempt, delay := range []time.Duration{0, 500 * time.Millisecond, time.Second} {
			if delay > 0 {
				time.Sleep(delay)
			}
			refreshed := m.Start(c, attempt == 0)
			if ok, _ := wait(refreshed, 2*time.Second); ok {
				return
			}
		}
		m.event("background_failed")
		writeLog.Info("pin_background_failed", "cid", c.String())
	}()
}

// State reports the receipt state and whether work is still pending.
func State(p *Flight) (string, bool) {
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

type request struct {
	CID       string `json:"cid"`
	TimeoutMS int    `json:"timeout_ms,omitempty"`
}

// Handler serves the private bounded pin endpoint.
func (m *Manager) Handler(supported func(cid.Cid) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req request
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || len(req.CID) > 128 || req.TimeoutMS < 0 || req.TimeoutMS > 60000 {
			http.Error(w, "invalid pin request", 400)
			return
		}
		c, err := cid.Decode(req.CID)
		if err != nil || supported == nil || !supported(c) {
			http.Error(w, "unsupported CID", 400)
			return
		}
		p := m.Start(c, false)
		if req.TimeoutMS > 0 {
			wait(p, time.Duration(req.TimeoutMS)*time.Millisecond)
		}
		state, pending := State(p)
		_, errText := p.result()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"cid": req.CID, "state": state, "pin_pending": pending, "error": errText})
	}
}
