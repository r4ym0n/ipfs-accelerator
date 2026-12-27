package engine

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/ipfs/go-cid"

	"ipfs-accelerator/internal/pinning"
)

// Numeric order is intentional. All changes to an active flight happen under
// flights.Mutex. Its origin remains immutable for gateway headers and logging.
type priority uint8

const (
	background priority = iota
	speculative
	confirmed
	demandPriority
)

func (p priority) String() string {
	return [...]string{"background", "speculative", "confirmed", "demand"}[p]
}
func priorityFor(origin string) priority {
	switch origin {
	case "demand":
		return demandPriority
	case "speculative":
		return speculative
	case "background":
		return background
	default:
		return confirmed
	}
}

const (
	maxActiveFlights      = 10
	maxNonDemandFlights   = 8
	maxLowPriorityFlights = 2
	maxBackgroundFlights  = 1
)

// Limit the whole low-priority cohort, not each source independently.
// Confirmed chain work may use eight slots: four production workers can
// transiently hold a metadata flight and its derived image. Leave two demand
// headroom slots inside the hard total of ten.
func (p *flights) full(level priority) bool {
	if len(p.active) >= maxActiveFlights {
		return true
	}
	if level == demandPriority {
		return false
	}
	if len(p.active) >= maxNonDemandFlights {
		return true
	}
	if level >= confirmed {
		return false
	}
	low, bg := 0, 0
	for _, f := range p.active {
		if f.priority <= speculative {
			low++
		}
		if f.priority == background {
			bg++
		}
	}
	return low >= maxLowPriorityFlights || (level == background && bg >= maxBackgroundFlights)
}

func (p *flights) current(f *flight) priority {
	p.Lock()
	defer p.Unlock()
	return f.priority
}

type downloadTask struct {
	CID      string `json:"cid"`
	Kind     string `json:"kind"`
	Source   string `json:"source"`
	Priority string `json:"priority"`
	Upstream string `json:"upstream,omitempty"`
}

type downloadSpec struct {
	CID   cid.Cid
	Limit int
	// Metadata means probe a verified root for a metadata image reference.
	Metadata    bool
	ReadGateway bool
	Upstream    string
	Pin         bool
	// FallbackReadd permits plain-response fallback import for image-shaped
	// traffic. Metadata uses a concurrent readd+CAR fallback because the
	// duplicate payload is tiny and the two gateway paths have independent tails.
	FallbackReadd    bool
	FallbackReaddCar bool
}

type downloadFactory func(downloadSpec) func(*flight)

// Local producers can submit content identifiers and bounded scheduling intent.
// Upstream is symbolic only; no caller-selected URL, arbitrary Peer address,
// Kubo endpoint or public demand priority.
func (p *flights) tasks(download downloadFactory, imageLimit int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req downloadTask
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF || len(req.CID) > 128 ||
			(req.Kind != "metadata" && req.Kind != "image" && req.Kind != "unknown") {
			http.Error(w, "invalid task", 400)
			return
		}
		c, err := cid.Decode(req.CID)
		if err != nil || !supported(c) {
			http.Error(w, "unsupported CID", 400)
			return
		}
		origin := ""
		switch req.Priority {
		case "background":
			if req.Source == "retry" {
				origin = "background"
			}
		case "speculative":
			if req.Source == "ipni" || req.Source == "platform" {
				origin = "speculative"
			}
		case "confirmed":
			if req.Source == "solana" || req.Source == "bsc" {
				origin = "warm"
			}
		}
		if origin == "" {
			http.Error(w, "invalid source or priority", 400)
			return
		}
		if req.Upstream != "" {
			validSource := req.Source == "solana" || req.Source == "bsc" || req.Source == "retry" || req.Source == "platform"
			if !validSource || (req.Upstream != "pump" && req.Upstream != "flap") {
				http.Error(w, "invalid upstream", 400)
				return
			}
		}
		limit := imageLimit
		if req.Kind == "metadata" {
			limit = 1 << 20
		}
		readGateway := req.Kind != "metadata" && limit > maxBytes
		probeMetadata := req.Kind == "metadata" || req.Kind == "unknown"
		f, state := p.launch(c, origin, false, download(downloadSpec{CID: c, Limit: limit, Metadata: probeMetadata, ReadGateway: readGateway, Upstream: req.Upstream, Pin: true, FallbackReadd: req.Kind == "image", FallbackReaddCar: req.Kind == "metadata"}))
		if f == nil {
			w.Header().Set("Retry-After", "1")
			http.Error(w, state, 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// Wait for the writer, not only the first verified fetch. A disconnected
		// producer never cancels shared work. Preserve the caller's own size bound.
		select {
		case <-r.Context().Done():
			return
		case <-f.done:
		}
		receiptLimit := limit
		if readGateway && c.Type() == cid.DagProtobuf {
			receiptLimit += 65536
		}
		if f.err != nil || f.writeErr != nil || f.bytes.Load() > int64(receiptLimit) {
			http.Error(w, "direct miss", 502)
			return
		}
		pinStateText, pinPending := pinning.State(p.pins.Current(c))
		json.NewEncoder(w).Encode(map[string]any{"cid": req.CID, "state": state, "origin": f.origin, "priority": p.current(f).String(), "blocks": f.count, "root_peer": f.peer, "fetch_ms": f.fetchTime.Milliseconds(), "total_ms": f.elapsed.Milliseconds(), "pin_state": pinStateText, "pin_pending": pinPending})
	}
}

func remainingHedge(delay time.Duration, f *flight, now time.Time) time.Duration {
	if f == nil || f.origin == "demand" || f.started.IsZero() {
		return delay
	}
	return max(0, delay-max(0, now.Sub(f.started)))
}
