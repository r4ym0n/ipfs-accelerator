package race

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car/v2"
	"github.com/ipld/go-car/v2/storage"
)

func fixtureCAR(t *testing.T, root cid.Cid, set ...blocks.Block) []byte {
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
	return buf.Bytes()
}

func fileFixture(t *testing.T, content []byte) (cid.Cid, blocks.Block, blocks.Block, []byte) {
	t.Helper()
	leaf := dag.NewRawNode(content)
	fs := unixfs.NewFSNode(unixfs.TFile)
	fs.AddBlockSize(uint64(len(content)))
	data, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(data)
	if err = root.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	return root.Cid(), root, leaf, fixtureCAR(t, root.Cid(), root, leaf)
}

func TestValidateCARExtractsUnixFSFile(t *testing.T) {
	want := []byte("verified image bytes")
	rootCID, root, leaf, carBytes := fileFixture(t, want)
	payload, count, err := ValidateCAR(rootCID, carBytes, MaxBytes)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, want) || count != 2 {
		t.Fatalf("payload=%q blocks=%d", payload, count)
	}
	_ = root
	_ = leaf
}

func TestValidateCARRawRoot(t *testing.T) {
	leaf := dag.NewRawNode([]byte("raw object"))
	payload, count, err := ValidateCAR(leaf.Cid(), fixtureCAR(t, leaf.Cid(), leaf), MaxBytes)
	if err != nil || string(payload) != "raw object" || count != 1 {
		t.Fatalf("payload=%q blocks=%d err=%v", payload, count, err)
	}
}

func TestValidateCARAllowsUnixFSOverheadAtFileLimit(t *testing.T) {
	const chunks = 16
	chunkLen := MaxBytes / chunks
	fs := unixfs.NewFSNode(unixfs.TFile)
	for range chunks {
		fs.AddBlockSize(uint64(chunkLen))
	}
	data, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(data)
	set := []blocks.Block{root}
	for i := range chunks {
		leaf := dag.NewRawNode(bytes.Repeat([]byte{byte(i)}, chunkLen))
		if err = root.AddNodeLink("", leaf); err != nil {
			t.Fatal(err)
		}
		set = append(set, leaf)
	}
	payload, count, err := ValidateCAR(root.Cid(), fixtureCAR(t, root.Cid(), set...), MaxBytes)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) != MaxBytes || count != chunks+1 {
		t.Fatalf("payload=%d blocks=%d", len(payload), count)
	}
}

func TestValidateCARConcatenatesRepeatedChunksInLinkOrder(t *testing.T) {
	leaf := dag.NewRawNode([]byte("chunk"))
	fs := unixfs.NewFSNode(unixfs.TFile)
	fs.AddBlockSize(uint64(5))
	fs.AddBlockSize(uint64(5))
	data, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(data)
	if err = root.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	if err = root.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	payload, count, err := ValidateCAR(root.Cid(), fixtureCAR(t, root.Cid(), root, leaf), MaxBytes)
	if err != nil || string(payload) != "chunkchunk" || count != 2 {
		t.Fatalf("payload=%q blocks=%d err=%v", payload, count, err)
	}
}

func TestValidateCARRejectsReferenceFanout(t *testing.T) {
	leaf := dag.NewRawNode(nil)
	emptyFS := func() *unixfs.FSNode {
		fs := unixfs.NewFSNode(unixfs.TFile)
		return fs
	}
	data, err := emptyFS().GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	inner := dag.NodeWithData(data)
	for range 64 {
		if err = inner.AddNodeLink("", leaf); err != nil {
			t.Fatal(err)
		}
	}
	outer := dag.NodeWithData(data)
	for range 64 {
		if err = outer.AddNodeLink("", inner); err != nil {
			t.Fatal(err)
		}
	}
	if payload, _, err := ValidateCAR(outer.Cid(), fixtureCAR(t, outer.Cid(), outer, inner, leaf), MaxBytes); err == nil || len(payload) != 0 {
		t.Fatal("accepted excessive reference fanout")
	}
}

func TestValidateCARRejectsIncompleteOrUnrelated(t *testing.T) {
	rootCID, root, leaf, good := fileFixture(t, []byte("abc"))
	extra := dag.NewRawNode([]byte("extra"))
	cases := map[string][]byte{
		"missing child": fixtureCAR(t, rootCID, root),
		"unrelated":     fixtureCAR(t, rootCID, root, leaf, extra),
		"wrong root":    fixtureCAR(t, leaf.Cid(), root, leaf),
	}
	bad := bytes.Clone(good)
	bad[len(bad)-1] ^= 1
	cases["damaged"] = bad
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if payload, _, err := ValidateCAR(rootCID, data, MaxBytes); err == nil || len(payload) != 0 {
				t.Fatal("accepted invalid CAR")
			}
		})
	}
}

func carGateway(t *testing.T, carBytes []byte, delay time.Duration) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("format") != "car" {
			http.Error(w, "format", 400)
			return
		}
		if delay != 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(carBytes)
	}))
}

func TestFetcherRacesCachesAndRejectsBadLane(t *testing.T) {
	rootCID, _, _, carBytes := fileFixture(t, []byte("raced image"))
	fast := carGateway(t, carBytes, 20*time.Millisecond)
	defer fast.Close()
	slow := carGateway(t, carBytes, 500*time.Millisecond)
	defer slow.Close()
	badData := bytes.Clone(carBytes)
	badData[len(badData)-1] ^= 1
	bad := carGateway(t, badData, 0)
	defer bad.Close()

	dir := t.TempDir()
	f, err := NewFetcher([]Lane{{Name: "bad", Base: bad.URL}, {Name: "fast", Base: fast.URL}, {Name: "slow", Base: slow.URL}}, filepath.Join(dir, "cache"), 2*time.Second, nil, 4)
	if err != nil {
		t.Fatal(err)
	}
	res, err := f.Fetch(context.Background(), rootCID)
	if err != nil {
		t.Fatal(err)
	}
	if res.Winner != "fast" || res.Cache || string(res.Payload) != "raced image" {
		t.Fatalf("unexpected result %+v", res)
	}
	again, err := f.Fetch(context.Background(), rootCID)
	if err != nil || !again.Cache || !bytes.Equal(again.Payload, res.Payload) {
		t.Fatalf("cache result %+v err=%v", again, err)
	}
	if _, err = os.Stat(filepath.Join(dir, "cache", rootCID.String())); err != nil {
		t.Fatal(err)
	}
}
