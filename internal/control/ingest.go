package control

import (
	"log"
	"sync"
	"time"
)

// EarlyOfferer is speculative CID prefill. It must not create token bindings.
type EarlyOfferer interface {
	Offer(ref string, meta bool) bool
}

type SourceStatus struct {
	mu          sync.RWMutex
	errors      map[string]string
	connectedAt map[string]time.Time
}

func NewSourceStatus() *SourceStatus {
	return &SourceStatus{errors: map[string]string{}, connectedAt: map[string]time.Time{}}
}

func (s *SourceStatus) Error(name, text string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.errors[name] = text
	s.mu.Unlock()
}

func (s *SourceStatus) Connected(name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	delete(s.errors, name)
	s.connectedAt[name] = time.Now()
	s.mu.Unlock()
}

func (s *SourceStatus) ConnectedSince(name string, since time.Time) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	at, ok := s.connectedAt[name]
	s.mu.RUnlock()
	return ok && !at.Before(since)
}

func (s *SourceStatus) Errors() map[string]string {
	out := map[string]string{}
	if s == nil {
		return out
	}
	s.mu.RLock()
	for key, value := range s.errors {
		out[key] = value
	}
	s.mu.RUnlock()
	return out
}

type CandidateSink struct {
	Store   *Store
	Queue   chan Candidate
	Sources *SourceStatus
}

func (s CandidateSink) Emit(cand Candidate, counterSource string) bool {
	if s.Store == nil || s.Queue == nil {
		return false
	}
	result, err := s.Store.Admission(s.Queue, cand, counterSource)
	if err != nil {
		log.Printf("candidate admission error source=%s chain=%s token=%s error=%v", cand.Source, cand.Chain, cand.Token, err)
		return false
	}
	token := cand.Token
	if token == "" {
		token = cand.Key
	}
	switch result.Reason {
	case "duplicate_token":
		log.Printf("candidate dup source=%s chain=%s token=%s first=%s lag_ms=%d", cand.Source, cand.Chain, token, result.FirstSource, result.LagMS)
	case "takeover":
		log.Printf("candidate takeover source=%s chain=%s token=%s first=%s failed", cand.Source, cand.Chain, token, result.FirstSource)
	case "queue_full":
		log.Printf("queue full; dropped candidate source=%s chain=%s token=%s", cand.Source, cand.Chain, token)
	}
	return result.Accepted
}

func (s CandidateSink) OfferImage(cand Candidate) bool {
	if s.Store == nil || s.Store.hooks.OfferImage == nil {
		return false
	}
	return s.Store.hooks.OfferImage(cand)
}

func (s CandidateSink) Incr(key string, n int64) {
	if s.Store != nil {
		_ = s.Store.Incr(key, n)
	}
}
