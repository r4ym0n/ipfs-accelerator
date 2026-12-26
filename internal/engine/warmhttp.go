package engine

import (
	"context"
	"errors"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// Recover only a verified flat DAG after a direct warm miss. Reuse the original
// deadline, Filebase admission limit and halt state. Never store the HTTP body
// under the root CID: emit just the missing verified leaves to the normal writer.
func (f *flight) recoverFlat(ctx context.Context, fb *rawFallback, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, error) {
	plan := f.planFile(root, limit)
	if plan == nil || ctx.Err() != nil {
		return nil, errors.New("no recoverable flat DAG")
	}
	body, reason := fb.read(ctx, root, plan)
	writeLog.Info("warm_dag_http", "cid", root.String(), "result", reason, "bytes", len(body))
	if reason != "file_verified" {
		return nil, errors.New(reason)
	}
	available := map[cid.Cid]blocks.Block{}
	f.progressMu.Lock()
	for _, b := range f.progress {
		available[b.Cid()] = b
	}
	f.progressMu.Unlock()
	found := map[cid.Cid]blocks.Block{root: available[root]}
	offset := len(plan.prefix)
	var missing []blocks.Block
	for i, c := range plan.ids {
		end := offset + int(plan.sizes[i])
		if found[c] == nil {
			var b blocks.Block
			if available[c] != nil {
				b = available[c]
			} else {
				var e error
				b, e = blocks.NewBlockWithCid(leafBytes(c, body[offset:end]), c)
				if e != nil {
					return nil, e
				}
				missing = append(missing, b)
			}
			found[c] = b
		}
		offset = end
	}
	ordered, e := validateLimit(root, found, limit)
	if e != nil {
		return nil, e
	}
	for _, b := range missing {
		if e := publish(b); e != nil {
			return nil, e
		}
	}
	return ordered, nil
}
