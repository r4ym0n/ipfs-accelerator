package engine

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"

	"ipfs-accelerator/internal/retrieval"
)

var writeLog = slog.New(slog.NewJSONHandler(os.Stdout, nil))

var errNoBlock = retrieval.ErrNoBlock
var errWritebackClosed = errors.New("writeback closed")

const writebackWorkers = 4

// Four writers per admitted flight, bounded by the existing flight pool.
// Queue references only. Fetch already limits the DAG to 65 distinct blocks.
// A gateway reader waits for verified data. Warm callers wait for persistence.
func (f *flight) pipeline(ctx context.Context, c cid.Cid, fetch func(func(blocks.Block) error) ([]blocks.Block, string, error), store func(context.Context, blocks.Block) error) {
	queue := make(chan blocks.Block, 65)
	var queueMu sync.RWMutex
	queueClosed := false
	var drained sync.WaitGroup
	var writeMu sync.Mutex
	writeFailed := func() bool {
		writeMu.Lock()
		defer writeMu.Unlock()
		return f.writeErr != nil
	}
	setWriteErr := func(err error) {
		writeMu.Lock()
		if f.writeErr == nil {
			f.writeErr = err
		}
		writeMu.Unlock()
	}
	for range writebackWorkers {
		drained.Add(1)
		go func() {
			defer drained.Done()
			for b := range queue {
				if writeFailed() {
					continue
				}
				if err := ctx.Err(); err != nil {
					setWriteErr(err)
					continue
				}
				if err := store(ctx, b); err != nil {
					setWriteErr(err)
					continue
				}
				f.bytes.Add(int64(len(b.RawData())))
			}
		}()
	}
	bs, peer, err := fetch(func(b blocks.Block) error {
		queueMu.RLock()
		defer queueMu.RUnlock()
		if queueClosed {
			return errWritebackClosed
		}
		select {
		case queue <- b:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	f.err, f.blocks, f.peer, f.count = err, bs, peer, len(bs)
	f.fetchTime = time.Since(f.started)
	f.readyAt.Store(time.Now().UnixNano())
	close(f.ready)
	queueMu.Lock()
	queueClosed = true
	close(queue)
	queueMu.Unlock()
	drained.Wait()
	written := f.bytes.Load()
	// Streaming transports may publish individually valid blocks before target
	// DAG membership is known. Once validation succeeds, receipts and copycat
	// accounting must describe the exact retained DAG, not speculative waste.
	if err == nil && f.writeErr == nil {
		var verifiedBytes int64
		for _, b := range bs {
			verifiedBytes += int64(len(b.RawData()))
		}
		f.bytes.Store(verifiedBytes)
		f.progressMu.Lock()
		f.progress = append([]blocks.Block(nil), bs...)
		f.progressMu.Unlock()
	}
	f.elapsed = time.Since(f.started)
	transfers := map[string]retrieval.PeerTransfer{}
	if f.transferStats != nil {
		transfers = f.transferStats.Snapshot()
	}
	httpTransfers := map[string]HTTPLaneTransfer{}
	if f.httpTransfers != nil {
		httpTransfers = f.httpTransfers.Snapshot()
	}
	writeLog.Info("bitswap_writeback", "cid", c.String(), "origin", f.origin, "peer", peer,
		"verified", err == nil, "result", directResult(err), "write_ok", f.writeErr == nil && err == nil, "written", written, "verified_written", f.bytes.Load(),
		"fetch_ms", f.fetchTime.Milliseconds(), "total_ms", f.elapsed.Milliseconds(),
		"after_fetch_ms", (f.elapsed - f.fetchTime).Milliseconds(), "transfers", transfers, "http_transfers", httpTransfers)
}

func directResult(err error) string {
	switch {
	case err == nil:
		return "verified"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, errNoBlock):
		return "no_verified_block"
	default:
		return "fetch_error"
	}
}
