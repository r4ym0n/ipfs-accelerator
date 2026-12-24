package engine

import (
	"bytes"
	"context"
	"testing"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car/v2"
	"github.com/ipld/go-car/v2/storage"

	"ipfs-accelerator/internal/retrieval"
)

func frame(t *testing.T, root cid.Cid, set ...blocks.Block) retrieval.CARJob {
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
	return retrieval.CARJob{CID: root.String(), Car: buf.Bytes()}
}
