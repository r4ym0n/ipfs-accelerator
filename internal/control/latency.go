package control

import (
	"sort"
	"sync"
)

type LatencySummary struct {
	N   int   `json:"n"`
	P50 int64 `json:"p50"`
	P90 int64 `json:"p90"`
	P99 int64 `json:"p99"`
}

type LatencyTracker struct {
	size int
	mu   sync.Mutex
	data map[string][]int64
}

func NewLatencyTracker(size int) *LatencyTracker {
	if size <= 0 {
		size = 2000
	}
	return &LatencyTracker{size: size, data: map[string][]int64{}}
}

func (l *LatencyTracker) Add(key string, value int64) {
	if l == nil || value < 0 {
		return
	}
	l.mu.Lock()
	rows := append(l.data[key], value)
	if len(rows) > l.size {
		rows = append([]int64(nil), rows[len(rows)-l.size:]...)
	}
	l.data[key] = rows
	l.mu.Unlock()
}

func (l *LatencyTracker) Summary() map[string]LatencySummary {
	out := map[string]LatencySummary{}
	if l == nil {
		return out
	}
	l.mu.Lock()
	snap := make(map[string][]int64, len(l.data))
	for key, rows := range l.data {
		snap[key] = append([]int64(nil), rows...)
	}
	l.mu.Unlock()
	for key, rows := range snap {
		if len(rows) == 0 {
			continue
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i] < rows[j] })
		n := len(rows)
		out[key] = LatencySummary{N: n, P50: rows[n/2], P90: rows[min(n-1, int(float64(n)*0.9))], P99: rows[min(n-1, int(float64(n)*0.99))]}
	}
	return out
}

var ControlLatency = NewLatencyTracker(2000)

func traceInt64(trace map[string]any, key string) (int64, bool) {
	switch value := trace[key].(type) {
	case int64:
		return value, true
	case int:
		return int64(value), true
	case float64:
		return int64(value), true
	default:
		return 0, false
	}
}

func recordLatency(cand Candidate, trace map[string]any) {
	for _, metric := range []string{"meta_ms", "image_ms", "pin_ms", "ready_ms"} {
		if value, ok := traceInt64(trace, metric); ok {
			ControlLatency.Add(metric+"."+cand.Chain, value)
		}
	}
	if value, ok := traceInt64(trace, "ready_ms"); ok {
		ControlLatency.Add("ready_ms.source."+cand.Source, value)
	}
	if cand.EventTS != 0 && cand.SeenMS != 0 {
		ControlLatency.Add("event_lag_ms.source."+cand.Source, cand.SeenMS-cand.EventTS*1000)
	}
}
