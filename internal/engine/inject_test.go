package engine

import (
	"bytes"
	"context"
	"testing"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car/v2"
	"github.com/ipld/go-car/v2/storage"
)

// Fixtures exercise validation only. They are never included in benchmark data.
func frame(t *testing.T, root cid.Cid, set ...blocks.Block) job {
	t.Helper()
	var buf bytes.Buffer
	w, err := storage.NewWritable(&buf, []cid.Cid{root}, car.WriteAsCarV1(true))
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range set {
		if err = w.Put(context.Background(), b.Cid().KeyString(), b.RawData()); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.Finalize(); err != nil {
		t.Fatal(err)
	}
	return job{CID: root.String(), Car: buf.Bytes()}
}

func TestValidateBeforeWrite(t *testing.T) {
	leaf := dag.NewRawNode([]byte("unit-test"))
	extra := dag.NewRawNode([]byte("extra"))
	f := unixfs.NewFSNode(unixfs.TFile)
	f.AddBlockSize(uint64(len(leaf.RawData())))
	data, err := f.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(data)
	if err = root.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	good := frame(t, root.Cid(), root, leaf)
	bs, e := ordered(good)
	if e != nil || len(bs) != 2 || !bs[0].Cid().Equals(leaf.Cid()) || !bs[1].Cid().Equals(root.Cid()) {
		t.Fatalf("order %v", e)
	}
	wrong := good
	wrong.CID = extra.Cid().String()
	wrongLeaf, err := blocks.NewBlockWithCid([]byte("wrong-bytes"), leaf.Cid())
	if err != nil {
		t.Fatal(err)
	}
	bad := good
	bad.Car = bytes.Clone(good.Car)
	bad.Car[len(bad.Car)-1] ^= 1
	for name, j := range map[string]job{
		"wrong root": wrong, "wrong leaf hash": frame(t, root.Cid(), root, wrongLeaf), "damaged": bad, "missing": frame(t, root.Cid(), root),
		"extra": frame(t, root.Cid(), root, leaf, extra), "absent root": frame(t, root.Cid(), leaf),
		"too large": {CID: root.Cid().String(), Car: make([]byte, maxBytes+65537)},
	} {
		t.Run(name, func(t *testing.T) {
			if b, e := ordered(j); e == nil || len(b) > 0 {
				t.Fatal("accepted bad input")
			}
		})
	}
}
