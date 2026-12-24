package control

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

type EngineMetrics interface {
	Metrics(context.Context) ([]byte, error)
}

type ControlAPI struct {
	Store         *Store
	Queue         chan Candidate
	Started       time.Time
	PublicGateway string
	SourceNames   []string
	SourceStatus  *SourceStatus
	Sources       map[string]bool
	Engine        EngineMetrics
	Shadow        *ShadowAuditor
}

func prometheusLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `"`, `\"`)
	return strings.ReplaceAll(value, "\n", `\n`)
}

func renderControlPrometheus(snapshot Snapshot) string {
	type sample struct {
		value  int64
		labels map[string]string
	}
	type group struct {
		help string
		kind string
		rows []sample
	}
	groups := map[string]*group{}
	add := func(name, help, kind string, value int64, labels map[string]string) {
		g := groups[name]
		if g == nil {
			g = &group{help: help, kind: kind}
			groups[name] = g
		}
		g.rows = append(g.rows, sample{value: value, labels: labels})
	}
	fixed := map[string]struct{ suffix, help string }{
		"candidates_seen":            {"candidates_seen_total", "Candidates admitted for processing."},
		"direct_written":             {"direct_written_total", "Successful direct accelerator writes."},
		"direct_miss":                {"direct_miss_total", "Failed direct accelerator writes."},
		"pin_background":             {"pin_background_total", "Verified imports whose pin continued in the background."},
		"pin_background_refresh":     {"pin_background_refresh_total", "Pins refreshed after the original pin stayed pending."},
		"pin_background_failed":      {"pin_background_failed_total", "Background pin refreshes not known to complete."},
		"metadata_parse_cache_hit":   {"metadata_parse_cache_hit_total", "Exact metadata parse cache hits."},
		"metadata_parse_cache_store": {"metadata_parse_cache_store_total", "Exact metadata parse cache stores."},
		"images_dedup_hit":           {"images_dedup_hit_total", "Image deduplication hits."},
		"images_local_hit":           {"images_local_hit_total", "Image local cache hits."},
		"queue_dropped":              {"queue_dropped_total", "Candidates dropped because the queue was full."},
		"retries_scheduled":          {"retries_scheduled_total", "Retry tasks scheduled."},
		"retry_dropped":              {"retry_dropped_total", "Retry tasks dropped."},
		"gave_up":                    {"gave_up_total", "Candidates abandoned after retries."},
		"worker_errors":              {"worker_errors_total", "Worker exceptions."},
	}
	for key, spec := range fixed {
		if value, ok := snapshot.Counters[key]; ok {
			add("ipfs_fetchd_"+spec.suffix, spec.help, "counter", value, nil)
		}
	}
	for key, value := range snapshot.Counters {
		if rest, ok := strings.CutPrefix(key, "feed_events_"); ok {
			chain, source, found := strings.Cut(rest, "_")
			if found && source != "" {
				add("ipfs_fetchd_feed_events_total", "Valid feed events accepted for admission.", "counter", value, map[string]string{"chain": chain, "source": source})
			}
		} else if rest, ok := strings.CutPrefix(key, "feed_connections_"); ok {
			chain, source, found := strings.Cut(rest, "_")
			if found && source != "" {
				add("ipfs_fetchd_feed_connections_total", "Feed connection or reconnection count.", "counter", value, map[string]string{"chain": chain, "source": source})
			}
		} else if rest, ok := strings.CutPrefix(key, "preheat_"); ok {
			outcome := ""
			for _, suffix := range []string{"_ok", "_failed"} {
				if strings.HasSuffix(rest, suffix) {
					outcome = strings.TrimPrefix(suffix, "_")
					rest = strings.TrimSuffix(rest, suffix)
					break
				}
			}
			chain, source, found := strings.Cut(rest, "_")
			if outcome != "" && found && source != "" {
				add("ipfs_fetchd_preheat_total", "Completed preheat attempts.", "counter", value, map[string]string{"chain": chain, "source": source, "ok": strconv.FormatBool(outcome == "ok")})
			}
		}
	}
	for status, count := range snapshot.Images {
		add("ipfs_fetchd_images", "Rows in the image result store by status.", "gauge", count, map[string]string{"status": status})
	}
	add("ipfs_fetchd_candidates", "Rows in the candidate store.", "gauge", snapshot.Candidates, nil)
	add("ipfs_fetchd_metadata_cache_entries", "Rows in the exact metadata parse cache.", "gauge", snapshot.MetadataCache, nil)
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	sort.Strings(names)
	var out strings.Builder
	for _, name := range names {
		g := groups[name]
		fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s %s\n", name, g.help, name, g.kind)
		for _, row := range g.rows {
			labelText := ""
			if len(row.labels) != 0 {
				keys := make([]string, 0, len(row.labels))
				for key := range row.labels {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				parts := make([]string, 0, len(keys))
				for _, key := range keys {
					parts = append(parts, key+`="`+prometheusLabel(row.labels[key])+`"`)
				}
				labelText = "{" + strings.Join(parts, ",") + "}"
			}
			fmt.Fprintf(&out, "%s%s %d\n", name, labelText, row.value)
		}
	}
	return out.String()
}

func renderShadowPrometheus(report ShadowReport) string {
	if report.CheckedAt == 0 {
		return ""
	}
	rows := map[string]int{
		"match": report.Matches, "python_missing": report.PythonMissing, "go_missing": report.GoMissing,
		"status_mismatch": report.StatusMismatch, "cid_mismatch": report.CIDMismatch,
		"fetch_error": report.FetchErrors,
	}
	var out strings.Builder
	out.WriteString("# HELP ipfs_fetchd_shadow_comparison_tokens Token outcomes in the active-active Python/Go shadow comparison.\n")
	out.WriteString("# TYPE ipfs_fetchd_shadow_comparison_tokens gauge\n")
	for _, result := range []string{"match", "python_missing", "go_missing", "status_mismatch", "cid_mismatch", "fetch_error"} {
		fmt.Fprintf(&out, `ipfs_fetchd_shadow_comparison_tokens{result="%s"} %d\n`, result, rows[result])
	}
	out.WriteString("# HELP ipfs_fetchd_shadow_compared_tokens Tokens old enough to compare in the latest shadow pass.\n")
	out.WriteString("# TYPE ipfs_fetchd_shadow_compared_tokens gauge\n")
	fmt.Fprintf(&out, "ipfs_fetchd_shadow_compared_tokens %d\n", report.Compared)
	return out.String()
}

func sourceRace(counters map[string]int64) map[string]map[string]int64 {
	out := map[string]map[string]int64{}
	for key, value := range counters {
		for _, spec := range []struct{ prefix, field string }{
			{"token_first_", "first"}, {"token_dup_lag_ms_", "lag_ms_sum"}, {"token_dup_", "dup"},
		} {
			if strings.HasPrefix(key, spec.prefix) {
				source := strings.TrimPrefix(key, spec.prefix)
				row := out[source]
				if row == nil {
					row = map[string]int64{}
					out[source] = row
				}
				row[spec.field] = value
				break
			}
		}
	}
	for _, row := range out {
		if row["dup"] != 0 {
			row["avg_lag_ms"] = row["lag_ms_sum"] / row["dup"]
		}
		delete(row, "lag_ms_sum")
	}
	return out
}

type tokenRowJSON struct {
	Chain       string  `json:"chain"`
	Token       string  `json:"token"`
	Symbol      string  `json:"symbol"`
	ImageKey    string  `json:"image_key"`
	CID         string  `json:"cid"`
	Status      string  `json:"status"`
	SourceURL   string  `json:"source_url"`
	UpdatedAt   int64   `json:"updated_at"`
	MetaCID     *string `json:"meta_cid"`
	MetaStatus  *string `json:"meta_status"`
	ReadyMS     *int64  `json:"ready_ms"`
	FirstSource *string `json:"first_source"`
	GatewayURL  string  `json:"gateway_url,omitempty"`
}

type recentImageJSON struct {
	ImageKey  string `json:"image_key"`
	Status    string `json:"status"`
	CID       string `json:"cid"`
	Bytes     int64  `json:"bytes"`
	Error     string `json:"error"`
	SourceURL string `json:"source_url"`
	UpdatedAt int64  `json:"updated_at"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	raw, _ := json.Marshal(value)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func (a *ControlAPI) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics/prometheus", a.prometheus)
	mux.HandleFunc("/health", a.health)
	mux.HandleFunc("/metrics", a.health)
	mux.HandleFunc("/images", a.images)
	mux.HandleFunc("/tokens/", a.token)
	mux.HandleFunc("/shadow", a.shadow)
	return mux
}

func (a *ControlAPI) prometheus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || a.Engine == nil {
		http.NotFound(w, r)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	body, err := a.Engine.Metrics(ctx)
	if err != nil {
		http.Error(w, "engine metrics unavailable", http.StatusServiceUnavailable)
		return
	}
	if snapshot, err := a.Store.Snapshot(); err == nil {
		extra := renderControlPrometheus(snapshot)
		if a.Shadow != nil {
			extra += renderShadowPrometheus(a.Shadow.Report())
		}
		if extra != "" {
			body = append([]byte(strings.TrimRight(string(body), "\n")+"\n"), []byte(extra)...)
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func (a *ControlAPI) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	snapshot, err := a.Store.Snapshot()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": "snapshot"})
		return
	}
	running := append([]string(nil), a.SourceNames...)
	sort.Strings(running)
	writeJSON(w, http.StatusOK, map[string]any{
		"counters": snapshot.Counters, "images": snapshot.Images, "candidates": snapshot.Candidates,
		"metadata_cache": snapshot.MetadataCache, "ok": true,
		"uptime_s": int64(time.Since(a.Started).Seconds()), "queue": len(a.Queue),
		"latency": ControlLatency.Summary(), "source_race": sourceRace(snapshot.Counters),
		"shadow": a.shadowSummary(),
		"sources": map[string]any{
			"bsc": a.Sources["bsc"], "shrine_bnb_ws": a.Sources["shrine_bnb_ws"],
			"bsc_ws": a.Sources["bsc_ws"], "solana": a.Sources["solana"],
			"solana_ws": a.Sources["solana_ws"], "robinhood": a.Sources["robinhood"],
			"fourmeme": a.Sources["fourmeme"], "running": running,
			"last_errors": a.SourceStatus.Errors(),
		},
	})
}

func (a *ControlAPI) shadowSummary() any {
	if a.Shadow == nil {
		return nil
	}
	return a.Shadow.Report()
}

func (a *ControlAPI) shadow(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || a.Shadow == nil {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, a.Shadow.Report())
}

func (a *ControlAPI) images(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			limit = min(200, max(1, parsed))
		}
	}
	rows, err := a.Store.RecentImages(limit)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "snapshot"})
		return
	}
	out := make([]recentImageJSON, 0, len(rows))
	for _, row := range rows {
		out = append(out, recentImageJSON{ImageKey: row.ImageKey, Status: row.Status, CID: row.CID, Bytes: row.Bytes,
			Error: row.Error, SourceURL: row.SourceURL, UpdatedAt: row.UpdatedAt})
	}
	writeJSON(w, http.StatusOK, map[string]any{"images": out})
}

func (a *ControlAPI) token(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 3 || parts[0] != "tokens" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	chain, _ := url.PathUnescape(parts[1])
	tokenText, _ := url.PathUnescape(parts[2])
	row, found, err := a.Store.TokenGet(chain, tokenText)
	if err != nil || !found {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	var firstSource *string
	if row.FirstSource != "" {
		firstSource = &row.FirstSource
	}
	out := tokenRowJSON{Chain: row.Chain, Token: row.Token, Symbol: row.Symbol, ImageKey: row.ImageKey,
		CID: row.CID, Status: row.Status, SourceURL: row.SourceURL, UpdatedAt: row.UpdatedAt,
		MetaCID: row.MetaCID, MetaStatus: row.MetaStatus, ReadyMS: row.ReadyMS, FirstSource: firstSource}
	if row.CID != "" && a.PublicGateway != "" {
		out.GatewayURL = strings.TrimRight(a.PublicGateway, "/") + "/ipfs/" + row.CID
	}
	writeJSON(w, http.StatusOK, out)
}
