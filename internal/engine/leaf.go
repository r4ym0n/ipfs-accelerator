package engine

import (
	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// Called by Fetch only after the individual hash and node checks succeed.
func (f *flight) noteBlock(b blocks.Block) {
	f.progressMu.Lock()
	f.progress = append(f.progress, b)
	f.progressMu.Unlock()
}

func (f *flight) hasBlock(c cid.Cid) bool {
	f.progressMu.Lock()
	defer f.progressMu.Unlock()
	for _, b := range f.progress {
		if b.Cid().Equals(c) {
			return true
		}
	}
	return false
}

// Only hedge a single missing raw leaf of a flat, verified UnixFS DAG.
// Never guess which child to request for directories, nested DAGs or partial roots.
func (f *flight) lastLeaf(root cid.Cid) (cid.Cid, []blocks.Block) {
	if root.Type() != cid.DagProtobuf {
		return cid.Undef, nil
	}
	f.progressMu.Lock()
	bs := append([]blocks.Block(nil), f.progress...)
	f.progressMu.Unlock()
	var rootBlock blocks.Block
	for _, b := range bs {
		if b.Cid().Equals(root) {
			rootBlock = b
			break
		}
	}
	if rootBlock == nil {
		return cid.Undef, nil
	}
	nd, err := dag.DecodeProtobuf(rootBlock.RawData())
	if err != nil {
		return cid.Undef, nil
	}
	seen := make(map[cid.Cid]bool)
	for _, b := range bs {
		seen[b.Cid()] = true
	}
	var missing cid.Cid
	for _, l := range nd.Links() {
		if l.Cid.Type() != cid.Raw || !supported(l.Cid) {
			return cid.Undef, nil
		}
		if !seen[l.Cid] {
			if missing.Defined() && !missing.Equals(l.Cid) {
				return cid.Undef, nil
			}
			missing = l.Cid
		}
	}
	return missing, bs
}

func assembleLeaf(root, target cid.Cid, bs []blocks.Block, data []byte) []byte {
	return assembleLeafLimit(root, target, bs, data, maxBytes)
}
func assembleLeafLimit(root, target cid.Cid, bs []blocks.Block, data []byte, limit int) []byte {
	if target.Type() != cid.Raw || len(data) == 0 {
		return nil
	}
	_, b := singleFile(target, data)
	if b == nil {
		return nil
	}
	found := map[cid.Cid]blocks.Block{target: b}
	total := len(data)
	for _, x := range bs {
		total += len(x.RawData())
		if total > limit+65536 {
			return nil
		}
		found[x.Cid()] = x
	}
	ordered, e := validateLimit(root, found, limit)
	if e != nil {
		return nil
	}
	body, e := fileBytesLimit(root, ordered, limit)
	if e != nil {
		return nil
	}
	return body
}
