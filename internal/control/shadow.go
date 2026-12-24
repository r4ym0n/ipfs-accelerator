package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

type ShadowRow struct {
	Chain        string `json:"chain"`
	Token        string `json:"token"`
	GoStatus     string `json:"go_status"`
	GoCID        string `json:"go_cid,omitempty"`
	PythonStatus string `json:"python_status,omitempty"`
	PythonCID    string `json:"python_cid,omitempty"`
	Result       string `json:"result"`
}

type ShadowReport struct {
	CheckedAt      int64       `json:"checked_at"`
	Compared       int         `json:"compared"`
	Matches        int         `json:"matches"`
	PythonMissing  int         `json:"python_missing"`
	GoMissing      int         `json:"go_missing"`
	Bidirectional  bool        `json:"bidirectional"`
	StatusMismatch int         `json:"status_mismatch"`
	CIDMismatch    int         `json:"cid_mismatch"`
	FetchErrors    int         `json:"fetch_errors"`
	Rows           []ShadowRow `json:"rows,omitempty"`
}

type ShadowAuditor struct {
	store     *Store
	pythonAPI string
	chains    map[string]bool
	client    *http.Client
	interval  time.Duration
	grace     time.Duration
	mu        sync.RWMutex
	report    ShadowReport
}

func validateShadowAPI(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("shadow Python API must be plain http://loopback:port")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return errors.New("shadow Python API must stay on loopback")
	}
	if u.Port() == "" {
		return errors.New("shadow Python API port is required")
	}
	return nil
}

func NewShadowAuditor(store *Store, pythonAPI string, chains ...string) (*ShadowAuditor, error) {
	if err := validateShadowAPI(pythonAPI); err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, chain := range chains {
		chain = strings.ToLower(strings.TrimSpace(chain))
		if chain != "" {
			allowed[chain] = true
		}
	}
	return &ShadowAuditor{store: store, pythonAPI: pythonAPI, chains: allowed, client: &http.Client{Timeout: 2500 * time.Millisecond},
		interval: 30 * time.Second, grace: 60 * time.Second}, nil
}

func (s *ShadowAuditor) chainAllowed(chain string) bool {
	return len(s.chains) == 0 || s.chains[strings.ToLower(chain)]
}

func (s *ShadowAuditor) Report() ShadowReport {
	if s == nil {
		return ShadowReport{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	report := s.report
	report.Rows = append([]ShadowRow(nil), s.report.Rows...)
	return report
}

type shadowPythonToken struct {
	Chain     string `json:"chain"`
	Token     string `json:"token"`
	CID       string `json:"cid"`
	Status    string `json:"status"`
	UpdatedAt int64  `json:"updated_at"`
}

func shadowTokenKey(chain, token string) string {
	return chain + ":" + strings.ToLower(token)
}

func (s *ShadowAuditor) pythonRecent(ctx context.Context) ([]shadowPythonToken, bool, error) {
	endpoint := s.pythonAPI + "/tokens?limit=100"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, false, err
	}
	response, err := s.client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return nil, false, nil
	}
	if response.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("python tokens status %d", response.StatusCode)
	}
	var decoded struct {
		Tokens []shadowPythonToken `json:"tokens"`
	}
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		return nil, false, err
	}
	return decoded.Tokens, true, nil
}

func compareShadowRows(goRow *RecentToken, pythonRow *shadowPythonToken) ShadowRow {
	out := ShadowRow{}
	switch {
	case goRow != nil:
		out.Chain, out.Token, out.GoStatus, out.GoCID = goRow.Chain, goRow.Token, goRow.Status, goRow.CID
	case pythonRow != nil:
		out.Chain, out.Token = pythonRow.Chain, pythonRow.Token
	}
	if pythonRow != nil {
		out.PythonStatus, out.PythonCID = pythonRow.Status, pythonRow.CID
	}
	switch {
	case goRow != nil && pythonRow == nil:
		out.Result = "python_missing"
	case goRow == nil && pythonRow != nil:
		out.Result = "go_missing"
	case pythonRow.Status != goRow.Status:
		out.Result = "status_mismatch"
	case goRow.Status == "ok" && pythonRow.CID != goRow.CID:
		out.Result = "cid_mismatch"
	default:
		out.Result = "match"
	}
	return out
}

func (s *ShadowAuditor) countResult(report *ShadowReport, result ShadowRow) {
	report.Compared++
	switch result.Result {
	case "match":
		report.Matches++
	case "python_missing":
		report.PythonMissing++
	case "go_missing":
		report.GoMissing++
	case "status_mismatch":
		report.StatusMismatch++
	case "cid_mismatch":
		report.CIDMismatch++
	default:
		report.FetchErrors++
	}
	if len(report.Rows) < 20 && result.Result != "match" {
		report.Rows = append(report.Rows, result)
	}
}

type shadowTokenResponse struct {
	Status string `json:"status"`
	CID    string `json:"cid"`
}

func (s *ShadowAuditor) compareOne(ctx context.Context, row RecentToken) ShadowRow {
	out := ShadowRow{Chain: row.Chain, Token: row.Token, GoStatus: row.Status, GoCID: row.CID}
	endpoint := fmt.Sprintf("%s/tokens/%s/%s", s.pythonAPI, url.PathEscape(row.Chain), url.PathEscape(row.Token))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		out.Result = "fetch_error"
		return out
	}
	response, err := s.client.Do(req)
	if err != nil {
		out.Result = "fetch_error"
		return out
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		out.Result = "python_missing"
		return out
	}
	if response.StatusCode != http.StatusOK {
		out.Result = "fetch_error"
		return out
	}
	var python shadowTokenResponse
	if err := json.NewDecoder(response.Body).Decode(&python); err != nil {
		out.Result = "fetch_error"
		return out
	}
	out.PythonStatus = python.Status
	out.PythonCID = python.CID
	switch {
	case python.Status != row.Status:
		out.Result = "status_mismatch"
	case row.Status == "ok" && python.CID != row.CID:
		out.Result = "cid_mismatch"
	default:
		out.Result = "match"
	}
	return out
}

func (s *ShadowAuditor) CompareOnce(ctx context.Context) (ShadowReport, error) {
	goRows, err := s.store.RecentTokens(100)
	if err != nil {
		return ShadowReport{}, err
	}
	now := time.Now().Unix()
	report := ShadowReport{CheckedAt: now}
	pythonRows, bidirectional, pythonErr := s.pythonRecent(ctx)
	if pythonErr != nil {
		report.FetchErrors = 1
		s.mu.Lock()
		s.report = report
		s.mu.Unlock()
		return report, nil
	}
	if bidirectional {
		report.Bidirectional = true
		goByKey := map[string]RecentToken{}
		pythonByKey := map[string]shadowPythonToken{}
		keys := map[string]bool{}
		for _, row := range goRows {
			if !s.chainAllowed(row.Chain) {
				continue
			}
			key := shadowTokenKey(row.Chain, row.Token)
			goByKey[key] = row
			keys[key] = true
		}
		for _, row := range pythonRows {
			if !s.chainAllowed(row.Chain) {
				continue
			}
			key := shadowTokenKey(row.Chain, row.Token)
			pythonByKey[key] = row
			keys[key] = true
		}
		orderedKeys := make([]string, 0, len(keys))
		for key := range keys {
			orderedKeys = append(orderedKeys, key)
		}
		sort.Strings(orderedKeys)
		for _, key := range orderedKeys {
			goRow, hasGo := goByKey[key]
			pythonRow, hasPython := pythonByKey[key]
			updated := int64(0)
			if hasGo {
				updated = goRow.UpdatedAt
			}
			if hasPython && pythonRow.UpdatedAt > updated {
				updated = pythonRow.UpdatedAt
			}
			if now-updated < int64(s.grace/time.Second) {
				continue
			}
			var goPointer *RecentToken
			var pythonPointer *shadowPythonToken
			if hasGo {
				goCopy := goRow
				goPointer = &goCopy
			}
			if hasPython {
				pythonCopy := pythonRow
				pythonPointer = &pythonCopy
			}
			result := compareShadowRows(goPointer, pythonPointer)
			s.countResult(&report, result)
		}
	} else {
		for _, row := range goRows {
			if !s.chainAllowed(row.Chain) {
				continue
			}
			if now-row.UpdatedAt < int64(s.grace/time.Second) {
				continue
			}
			result := s.compareOne(ctx, row)
			s.countResult(&report, result)
		}
	}
	s.mu.Lock()
	s.report = report
	s.mu.Unlock()
	return report, nil
}

func (s *ShadowAuditor) Run(ctx context.Context) {
	if s == nil {
		return
	}
	compareCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	_, _ = s.CompareOnce(compareCtx)
	cancel()
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			compareCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			_, _ = s.CompareOnce(compareCtx)
			cancel()
		}
	}
}
