package engine

import (
	"bytes"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// Use the original encoded root, including its exact protobuf framing.
type flatPlan struct {
	prefix []byte
	size   int
	ids    []cid.Cid
	sizes  []uint64
}

func (f *flight) planFile(root cid.Cid, limit int) *flatPlan {
	if root.Type() != cid.DagProtobuf || !supported(root) {
		return nil
	}
	f.progressMu.Lock()
	var b blocks.Block
	for _, x := range f.progress {
		if x.Cid().Equals(root) {
			b = x
			break
		}
	}
	f.progressMu.Unlock()
	if b == nil {
		return nil
	}
	got, e := root.Prefix().Sum(b.RawData())
	if e != nil || !got.Equals(root) {
		return nil
	}
	nd, e := dag.DecodeProtobuf(b.RawData())
	if e != nil || len(nd.Links()) == 0 || len(nd.Links()) > 64 {
		return nil
	}
	fs, e := unixfs.FSNodeFromBytes(nd.Data())
	if e != nil || fs.Type() != unixfs.TFile || fs.FileSize() == 0 || fs.FileSize() > uint64(limit) || len(fs.BlockSizes()) != len(nd.Links()) {
		return nil
	}
	p := &flatPlan{prefix: fs.Data(), size: int(fs.FileSize()), sizes: fs.BlockSizes()}
	remaining := p.size - len(p.prefix)
	if remaining < 0 {
		return nil
	}
	for i, l := range nd.Links() {
		if !supported(l.Cid) || p.sizes[i] > uint64(remaining) {
			return nil
		}
		remaining -= int(p.sizes[i])
		p.ids = append(p.ids, l.Cid)
	}
	if remaining != 0 {
		return nil
	}
	return p
}

func (p *flatPlan) verify(data []byte) bool {
	if len(data) != p.size || !bytes.HasPrefix(data, p.prefix) {
		return false
	}
	offset := len(p.prefix)
	for i, c := range p.ids {
		end := offset + int(p.sizes[i])
		got, e := c.Prefix().Sum(leafBytes(c, data[offset:end]))
		if e != nil || !got.Equals(c) {
			return false
		}
		offset = end
	}
	return offset == len(data)
}

// A classic UnixFS leaf hashes the encoded protobuf, not its payload.
// Noncanonical or nested children cannot match and fail closed.
func leafBytes(c cid.Cid, data []byte) []byte {
	if c.Type() == cid.DagProtobuf {
		return dag.NodeWithData(unixfs.FilePBData(data, uint64(len(data)))).RawData()
	}
	return data
}
