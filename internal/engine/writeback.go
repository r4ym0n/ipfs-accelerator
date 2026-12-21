package engine

import (
	"context"
	"log/slog"
	"os"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

var writeLog = slog.New(slog.NewJSONHandler(os.Stdout, nil))

// One writer per admitted flight, bounded by the existing six-flight pool.
// Queue references only. Fetch already limits the DAG to 65 distinct blocks.
// A gateway reader waits for verified data. Warm callers wait for persistence.
func (f *flight) pipeline(ctx context.Context, c cid.Cid, fetch func(func(blocks.Block) error) ([]blocks.Block, string, error), store func(context.Context, blocks.Block) error) {
	queue := make(chan blocks.Block, 65)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for b := range queue {
			if f.writeErr != nil {
				continue
			}
			if ctx.Err() != nil {
				f.writeErr = ctx.Err()
				continue
			}
			if err := store(ctx, b); err != nil {
				f.writeErr = err
				continue
			}
			f.bytes.Add(int64(len(b.RawData())))
		}
	}()
	bs, peer, err := fetch(func(b blocks.Block) error {
		select {
		case queue <- b:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	f.err, f.blocks, f.peer, f.count = err, bs, peer, len(bs)
	f.fetchTime = time.Since(f.started)
	close(f.ready)
	close(queue)
	<-drained
	f.elapsed = time.Since(f.started)
	if f.writeErr != nil || err == nil {
		writeLog.Info("bitswap_writeback", "cid", c.String(), "origin", f.origin, "peer", peer,
			"verified", err == nil, "write_ok", f.writeErr == nil, "written", f.bytes.Load(),
			"fetch_ms", f.fetchTime.Milliseconds(), "total_ms", f.elapsed.Milliseconds(),
			"after_fetch_ms", (f.elapsed - f.fetchTime).Milliseconds())
	}
}
