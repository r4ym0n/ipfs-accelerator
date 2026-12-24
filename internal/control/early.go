package control

import (
	"context"
	"sync"
	"time"
)

type earlyKey struct {
	meta bool
	cid  string
	tail string
}

// EarlyRoots performs bounded speculative transport work before token admission.
// It never records token ownership or pin state; admitted workers remain authoritative.
type EarlyRoots struct {
	transport Transport
	source    string
	mu        sync.Mutex
	active    map[earlyKey]bool
	recent    map[earlyKey]time.Time
}

func NewEarlyRoots(transport Transport, source string) *EarlyRoots {
	return &EarlyRoots{transport: transport, source: source, active: map[earlyKey]bool{}, recent: map[earlyKey]time.Time{}}
}

func (e *EarlyRoots) Offer(ref string, meta bool) bool {
	if e == nil || e.transport == nil {
		return false
	}
	normalized := ref
	if !meta {
		normalized = ImageHint(ref)
	}
	cidText, tail := SplitIPFSRef(normalized)
	if cidText == "" || !SupportedRoot(cidText) || (meta && tail != "") {
		return false
	}
	identity := CIDIdentityKey(cidText)
	if identity == "" {
		return false
	}
	key := earlyKey{meta: meta, cid: identity, tail: tail}
	now := time.Now()
	e.mu.Lock()
	if e.active[key] || len(e.active) >= 4 || now.Before(e.recent[key]) {
		e.mu.Unlock()
		return false
	}
	e.active[key] = true
	e.mu.Unlock()
	go e.run(key, normalized, cidText, tail)
	return true
}

func (e *EarlyRoots) run(key earlyKey, normalized, cidText, tail string) {
	defer func() {
		e.mu.Lock()
		delete(e.active, key)
		e.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	target := cidText
	if tail != "" {
		_, child, err := e.transport.ResolvePath(ctx, normalized)
		if err != nil || child == "" {
			return
		}
		target = child
	}
	limit := 5 << 20
	kind := "image"
	if key.meta {
		limit = 1 << 20
		kind = "metadata"
	}
	_, err := e.transport.Warm(ctx, WarmRequest{CID: target, Kind: kind, Source: e.source, Priority: "speculative", Timeout: 6500 * time.Millisecond, MaxBytes: limit})
	if err == nil && !key.meta {
		e.mu.Lock()
		if len(e.recent) >= 512 {
			for oldest := range e.recent {
				delete(e.recent, oldest)
				break
			}
		}
		e.recent[key] = time.Now().Add(30 * time.Second)
		e.mu.Unlock()
	}
}
