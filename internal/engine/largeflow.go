package engine

import (
	"context"
	"github.com/ipfs/go-cid"
	"io"
	"sync/atomic"
	"time"
)

// Track a native full GET while the direct branch verifies the root.
// Progress coalesces into one notification. A stalled native read must
// not consume the entire gateway deadline.
type largeWatch struct {
	progress chan struct{}
	done     chan bool
	bytes    atomic.Int64
}

func newWatch() *largeWatch {
	return &largeWatch{progress: make(chan struct{}, 1), done: make(chan bool, 1)}
}

type watchedBody struct {
	io.ReadCloser
	watch *largeWatch
}

func (b watchedBody) Read(p []byte) (int, error) {
	n, e := b.ReadCloser.Read(p)
	if n > 0 {
		b.watch.bytes.Add(int64(n))
		select {
		case b.watch.progress <- struct{}{}:
		default:
		}
	}
	return n, e
}
func (w *largeWatch) beforeWave(ctx context.Context, quiet time.Duration) string {
	select {
	case <-ctx.Done():
		return "canceled"
	case ok := <-w.done:
		if ok {
			return "native_complete"
		}
		return "native_failed"
	case <-w.progress:
	default:
		return "racing"
	}
	timer := time.NewTimer(quiet)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return "canceled"
		case ok := <-w.done:
			if ok {
				return "native_complete"
			}
			return "native_failed"
		case <-w.progress:
			timer.Reset(quiet)
		case <-timer.C:
			return "stalled"
		}
	}
}

// Retain the four individual WANT streams of the original large-file path.
// The batch scheduler decides which unresolved CIDs need a second source.
func (n *Network) sendSingles(ctx context.Context, s *source, ids []cid.Cid, out chan<- batchReply) {
	for _, c := range ids {
		go func() {
			b := n.ask(ctx, s, c)
			select {
			case out <- batchReply{c: c, r: result{block: b, id: s.addr.ID}}:
			case <-ctx.Done():
			}
		}()
	}
}
