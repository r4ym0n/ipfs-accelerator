package engine

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type observations struct {
	admissions, promotions, finishes, responses, delivered       *prometheus.CounterVec
	fallbackTriggered, fallbackWon, fallbackResults, deadline504 *prometheus.CounterVec
	active, copycatEntries, copycatBytes                         *prometheus.GaugeVec
	latency                                                      *prometheus.HistogramVec
	handler                                                      http.Handler
}

func newObservations() *observations {
	reg := prometheus.NewRegistry()
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		v := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "ipfs_accelerator_" + name, Help: help}, labels)
		reg.MustRegister(v)
		return v
	}
	o := &observations{
		delivered:         counter("gateway_deliveries_total", "Successful public GET response writes by reported winner and flight.", "route", "winner", "flight"),
		admissions:        counter("tasks_total", "Shared engine admission attempts.", "priority", "result"),
		promotions:        counter("promotions_total", "Priority increases for an existing CID.", "from", "to"),
		finishes:          counter("flights_total", "Completed direct engine tasks by initial priority and outcome.", "initial", "result"),
		responses:         counter("gateway_requests_total", "Public requests, including failed writes.", "route", "status", "flight"),
		fallbackTriggered: counter("fallback_triggered_total", "External HTTP fallback reads started.", "peer"),
		fallbackWon:       counter("fallback_won_total", "External HTTP fallback reads that supplied the winning response.", "peer"),
		fallbackResults:   counter("fallback_results_total", "External HTTP fallback read outcomes.", "peer", "result"),
		deadline504:       counter("deadline_504_total", "Shared gateway reads reaching the internal deadline.", "direct", "fallback", "pinata"),
		active:            prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "ipfs_accelerator_active", Help: "Direct tasks including pending writes."}, []string{"priority"}),
		copycatEntries:    prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "ipfs_accelerator_copycat_entries", Help: "Verified copycat cache entries by tier."}, []string{"tier"}),
		copycatBytes:      prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "ipfs_accelerator_copycat_bytes", Help: "Verified copycat cache bytes by tier."}, []string{"tier"}),
		latency:           prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "ipfs_accelerator_gateway_duration_seconds", Help: "Time spent serving public requests, including writes.", Buckets: []float64{.005, .025, .1, .2, .5, 1, 2, 3, 5, 10}}, []string{"route"}),
	}
	reg.MustRegister(o.active, o.copycatEntries, o.copycatBytes, o.latency)
	for p := background; p <= demandPriority; p++ {
		o.active.WithLabelValues(p.String()).Set(0)
	}
	for _, tier := range []string{"hot", "speculative", "gateway"} {
		o.copycatEntries.WithLabelValues(tier).Set(0)
		o.copycatBytes.WithLabelValues(tier).Set(0)
	}
	o.handler = promhttp.HandlerFor(reg, promhttp.HandlerOpts{DisableCompression: true, MaxRequestsInFlight: 2})
	return o
}

func (o *observations) copycatTier(tier string, entries int, bytes int64) {
	if o == nil {
		return
	}
	o.copycatEntries.WithLabelValues(tier).Set(float64(entries))
	o.copycatBytes.WithLabelValues(tier).Set(float64(bytes))
}

func (o *observations) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t := time.Now()
		route := "other"
		if strings.HasPrefix(r.URL.Path, "/ipfs/") {
			route = "ipfs"
		} else if strings.HasPrefix(r.URL.Path, "/ipfs_v2/") {
			route = "ipfs_v2"
		}
		stats := &responseStats{ResponseWriter: w}
		next.ServeHTTP(stats, r)
		status := strconv.Itoa(stats.status)
		if r.Context().Err() != nil {
			status = "canceled"
		} else if stats.failed {
			status = "write_failed"
		}
		state := w.Header().Get("X-Accelerator-Flight")
		switch state {
		case "recent_http", "recent", "new", "join", "hit", "start", "join_early", "join_demand", "join_warm", "join_background", "join_speculative", "kubo_first", "busy", "local_root":
		default:
			state = "other"
		}
		o.responses.WithLabelValues(route, status, state).Inc()
		if r.Method == "GET" && (status == "200" || status == "206") {
			winner := w.Header().Get("X-Accelerator-Winner")
			switch winner {
			case "kubo", "bitswap", "kubo_stream", "filebase", "pinata", "cache":
			default:
				winner = "other"
			}
			o.delivered.WithLabelValues(route, winner, state).Inc()
		}
		o.latency.WithLabelValues(route).Observe(time.Since(t).Seconds())
	})
}
