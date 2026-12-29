package engine

import (
	"context"
	"time"

	"github.com/ipfs/go-cid"
)

const (
	maxQueuedReads    = 96
	maxRecentFailures = 1024
)

type recentFailure struct {
	count       int
	last, retry time.Time
}

// Called under g.mu only for the active generation. No negative entry on
// cancellation, overload or a request outside the supported size envelope.
func (g *gatewayReader) remember(c cid.Cid, status int, now time.Time) {
	if status == 200 {
		delete(g.failures, c)
		return
	}
	switch status {
	case 404, 410, 429, 502, 504:
	default:
		return
	}
	f, exists := g.failures[c]
	if !exists && len(g.failures) >= maxRecentFailures {
		for k, v := range g.failures {
			if now.Sub(v.last) > 30*time.Second {
				delete(g.failures, k)
			}
		}
		if len(g.failures) >= maxRecentFailures {
			return
		}
	}
	if now.Sub(f.last) > 30*time.Second {
		f = recentFailure{}
	}
	f.last = now
	f.count = min(f.count+1, 7)
	if f.count >= 2 {
		f.retry = now.Add((250 * time.Millisecond) << (f.count - 2))
	}
	g.failures[c] = f
}

func (g *gatewayReader) runRead(ctx context.Context, c cid.Cid, j *sharedRead) {
	defer j.cancel()
	result := readResult{gatewayReply: gatewayReply{status: 503}, state: "queue_timeout", direct: "not_started", winner: "none"}
	if !j.reserved {
		lane := j.lane
		if lane == nil {
			lane = g.slots
		}
		select {
		case lane <- struct{}{}:
			g.mu.Lock()
			if j.readers > 0 {
				j.reserved = true
			} else {
				<-lane
			}
			g.observeReaders()
			g.mu.Unlock()
		case <-time.After(g.queueBudget):
		case <-ctx.Done():
		}
	}
	queued := time.Since(j.started)
	queueOutcome := "immediate"
	if j.queued {
		queueOutcome = "queue_timeout"
		if j.reserved {
			queueOutcome = "queued"
		} else if ctx.Err() != nil {
			queueOutcome = "deadline"
		}
	}
	if g.obs != nil {
		g.obs.readQueue.WithLabelValues(queueOutcome).Observe(queued.Seconds())
	}
	if j.reserved && ctx.Err() == nil {
		result = g.fetchMode(ctx, c, !j.fast, j.started)
	}
	result.queueMS = queued.Milliseconds()
	g.mu.Lock()
	j.result = result
	if j.readers == 0 {
		result.stream.discard()
	}
	if g.active[c] == j {
		delete(g.active, c)
		g.keepFile(c, result, time.Now())
		g.remember(c, result.status, time.Now())
	}
	close(j.done)
	g.mu.Unlock()
}
