// Offline audit of recovered flat UnixFS files. Never trust a 200 alone.
package main

import (
	"bytes"
	"encoding/json"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	"github.com/ipfs/boxo/ipld/unixfs"
	"github.com/ipfs/go-cid"
	"os"
	"path/filepath"
	"strings"
)

type audit struct {
	CID                      string
	Size                     uint64
	Links, Raw, PB, Distinct int
	Verified                 bool
	Reason                   string
}

func check(path string) (a audit) {
	name := strings.TrimSuffix(path, ".root")
	a.CID = filepath.Base(name)
	root, e := cid.Decode(a.CID)
	if e != nil {
		panic(e)
	}
	b, e := os.ReadFile(path)
	if e != nil {
		panic(e)
	}
	h, e := root.Prefix().Sum(b)
	if e != nil || !h.Equals(root) {
		a.Reason = "root"
		return
	}
	node, e := dag.DecodeProtobuf(b)
	if e != nil {
		a.Reason = "protobuf"
		return
	}
	fs, e := unixfs.FSNodeFromBytes(node.Data())
	if e != nil || fs.Type() != unixfs.TFile {
		a.Reason = "not-file"
		return
	}
	a.Size = fs.FileSize()
	a.Links = len(node.Links())
	seen := map[cid.Cid]bool{}
	for _, link := range node.Links() {
		seen[link.Cid] = true
		switch link.Cid.Type() {
		case cid.Raw:
			a.Raw++
		case cid.DagProtobuf:
			a.PB++
		}
	}
	a.Distinct = len(seen)
	body, e := os.ReadFile(name + ".body")
	if e != nil || uint64(len(body)) != a.Size || !bytes.HasPrefix(body, fs.Data()) || len(fs.BlockSizes()) != a.Links {
		a.Reason = "length/prefix"
		return
	}
	body = body[len(fs.Data()):]
	for i, l := range node.Links() {
		n := fs.BlockSizes()[i]
		if n > uint64(len(body)) {
			a.Reason = "short"
			return
		}
		data := body[:n]
		body = body[n:]
		if l.Cid.Type() == cid.DagProtobuf {
			wrapped := dag.NodeWithData(unixfs.WrapData(data)).RawData()
			if h, e := l.Cid.Prefix().Sum(wrapped); e == nil && h.Equals(l.Cid) {
				data = wrapped
			} else {
				data = dag.NodeWithData(unixfs.FilePBData(data, n)).RawData()
			}
		} else if l.Cid.Type() != cid.Raw {
			a.Reason = "unsupported"
			return
		}
		got, e := l.Cid.Prefix().Sum(data)
		if e != nil || !got.Equals(l.Cid) {
			a.Reason = "leaf"
			return
		}
	}
	a.Verified = len(body) == 0
	return
}
func main() {
	for _, dir := range os.Args[1:] {
		paths, _ := filepath.Glob(filepath.Join(dir, "*.root"))
		for _, p := range paths {
			json.NewEncoder(os.Stdout).Encode(check(p))
		}
	}
}
