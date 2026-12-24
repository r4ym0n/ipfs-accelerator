package control

import "log"

// EarlyOfferer is speculative CID prefill. It must not create token bindings.
type EarlyOfferer interface {
	Offer(ref string, meta bool) bool
}

type CandidateSink struct {
	Store *Store
	Queue chan Candidate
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
