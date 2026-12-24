package retrieval

import (
	"errors"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// Validate orders a complete bounded UnixFS block set using the transport default budget.
func Validate(root cid.Cid, found map[cid.Cid]blocks.Block) ([]blocks.Block, error) {
	return ValidateLimit(root, found, MaxBytes)
}

// ValidateLimit orders a complete UnixFS block set and rejects missing or unrelated blocks.
func ValidateLimit(root cid.Cid, found map[cid.Cid]blocks.Block, limit int) ([]blocks.Block, error) {
	var out []blocks.Block
	seen := map[cid.Cid]bool{}
	var walk func(cid.Cid, int) error
	walk = func(c cid.Cid, depth int) error {
		if depth > 8 || found[c] == nil {
			return errors.New("missing block or depth")
		}
		if seen[c] {
			return nil
		}
		seen[c] = true
		b := found[c]
		if c.Type() == cid.DagProtobuf {
			n, e := dag.DecodeProtobuf(b.RawData())
			if e != nil {
				return e
			}
			f, e := unixfs.FSNodeFromBytes(n.Data())
			if e != nil {
				return e
			}
			if (f.Type() != unixfs.TFile && f.Type() != unixfs.TRaw) || f.FileSize() > uint64(limit) || len(n.Links()) > 64 {
				return errors.New("unsupported UnixFS")
			}
			for _, l := range n.Links() {
				if e = walk(l.Cid, depth+1); e != nil {
					return e
				}
			}
		}
		out = append(out, b)
		return nil
	}
	if e := walk(root, 0); e != nil {
		return nil, e
	}
	if len(out) != len(found) {
		return nil, errors.New("unrelated blocks")
	}
	return out, nil
}
