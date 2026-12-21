package engine

import (
	"encoding/json"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"net/url"
	"strings"
)

// Called only for a hash-verified metadata root. Never fetch the URL's host.
func logoRoot(b blocks.Block) cid.Cid {
	data := b.RawData()
	if len(data) > 1<<20 {
		return cid.Undef
	}
	if b.Cid().Type() == cid.DagProtobuf {
		n, e := dag.DecodeProtobuf(data)
		if e != nil || len(n.Links()) != 0 {
			return cid.Undef
		}
		f, e := unixfs.FSNodeFromBytes(n.Data())
		if e != nil || (f.Type() != unixfs.TRaw && f.Type() != unixfs.TFile) || f.FileSize() != uint64(len(f.Data())) {
			return cid.Undef
		}
		data = f.Data()
	}
	var m map[string]json.RawMessage
	var ref string
	if json.Unmarshal(data, &m) != nil || json.Unmarshal(m["image"], &ref) != nil || len(ref) > 2048 {
		return cid.Undef
	}
	u, e := url.Parse(strings.TrimSpace(ref))
	if e != nil || u.User != nil {
		return cid.Undef
	}
	var key string
	switch {
	case u.Scheme == "ipfs" && u.Path == "":
		key = u.Host
	case (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && strings.HasPrefix(u.Path, "/ipfs/"):
		key = strings.TrimPrefix(u.Path, "/ipfs/")
	default:
		return cid.Undef
	}
	if len(key) > 128 || strings.Contains(key, "/") {
		return cid.Undef
	}
	c, e := cid.Decode(key)
	if e != nil || !supported(c) || c.Equals(b.Cid()) {
		return cid.Undef
	}
	return c
}
