package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	chunker "github.com/ipfs/boxo/chunker"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

func deterministicBody(size int, seed int64) []byte {
	body := make([]byte, size)
	rand.New(rand.NewSource(seed)).Read(body)
	return body
}

func fileFixture(t *testing.T, payload string) (*dag.ProtoNode, blocks.Block) {
	t.Helper()
	leaf := dag.NewRawNode([]byte(payload))
	fs := unixfs.NewFSNode(unixfs.TFile)
	fs.AddBlockSize(uint64(len(leaf.RawData())))
	data, err := fs.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(data)
	if err = root.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	return root, leaf
}

func testWarmHTTP(server *httptest.Server) *warmHTTPRace {
	return &warmHTTPRace{enabled: true, client: server.Client(), upstreams: map[string]string{}, fallbacks: []string{server.URL}}
}

func TestWarmHTTPRawCandidate(t *testing.T) {
	b := dag.NewRawNode([]byte("raw-image"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+b.Cid().String() || r.URL.RawQuery != "" {
			t.Error(r.URL.String())
		}
		_, _ = w.Write(b.RawData())
	}))
	defer srv.Close()
	stats := newHTTPTransferStats()
	ctx := withHTTPTransferStats(context.Background(), stats)
	bs, lane, err := testWarmHTTP(srv).fetch(ctx, b.Cid(), len(b.RawData()), "", false)
	if err != nil || lane != "fallback-0-raw" || len(bs) != 1 || !bs[0].Cid().Equals(b.Cid()) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	row := stats.Snapshot()[lane]
	if row.Requests != 1 || row.PayloadBytes != int64(len(b.RawData())) {
		t.Fatalf("%+v", stats.Snapshot())
	}
}

func TestWarmHTTPFallbackReaddCandidate(t *testing.T) {
	body := deterministicBody(300000, 281)
	root, found, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	var plainRequests, carRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			carRequests.Add(1)
			http.NotFound(w, r)
			return
		}
		plainRequests.Add(1)
		if r.URL.Path != "/ipfs/"+root.String() {
			t.Error(r.URL.String())
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).fetch(context.Background(), root, maxBytes, "", false)
	if err != nil || lane != "fallback-0-readd" || len(bs) != len(found) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	if plainRequests.Load() != 1 || carRequests.Load() != 0 {
		t.Fatalf("plain=%d car=%d", plainRequests.Load(), carRequests.Load())
	}
}

func TestWarmHTTPReaddFallsBackToCarAfterMismatch(t *testing.T) {
	root, leaf := fileFixture(t, "car-after-readd-mismatch")
	fixture := frame(t, root.Cid(), root, leaf)
	var plainRequests, carRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "" {
			plainRequests.Add(1)
			_, _ = w.Write([]byte("plain response with another layout"))
			return
		}
		carRequests.Add(1)
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).fetch(context.Background(), root.Cid(), maxBytes, "", false)
	if err != nil || lane != "fallback-0-car" || len(bs) != 2 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	if plainRequests.Load() != 1 || carRequests.Load() != 1 {
		t.Fatalf("plain=%d car=%d", plainRequests.Load(), carRequests.Load())
	}
}

func TestWarmHTTPReaddCarRacesAndPlainCanWin(t *testing.T) {
	body := []byte(`{"image":"ipfs://x","name":"metadata-race"}`)
	root, found, err := importUnixFSBlocks(body, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	fixture := frame(t, root, found[root])
	var plainRequests, carRequests atomic.Int32
	plainStarted, carStarted := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "" {
			plainRequests.Add(1)
			close(plainStarted)
			<-carStarted
			_, _ = w.Write(body)
			return
		}
		carRequests.Add(1)
		close(carStarted)
		<-plainStarted
		time.Sleep(100 * time.Millisecond)
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).readdCarFallback().fetch(context.Background(), root, maxBytes, "", false)
	if err != nil || lane != "fallback-0-readd" || len(bs) != 1 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	if plainRequests.Load() != 1 || carRequests.Load() != 1 {
		t.Fatalf("plain=%d car=%d", plainRequests.Load(), carRequests.Load())
	}
}

func TestWarmHTTPReaddCarRacesAndCarCanWin(t *testing.T) {
	root, leaf := fileFixture(t, "car-wins-concurrent-race")
	fixture := frame(t, root.Cid(), root, leaf)
	var plainRequests, carRequests atomic.Int32
	plainStarted, carStarted := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "" {
			plainRequests.Add(1)
			close(plainStarted)
			<-carStarted
			_, _ = w.Write([]byte("plain response with another layout"))
			return
		}
		carRequests.Add(1)
		close(carStarted)
		<-plainStarted
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).readdCarFallback().fetch(context.Background(), root.Cid(), maxBytes, "", false)
	if err != nil || lane != "fallback-0-car" || len(bs) != 2 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	if plainRequests.Load() != 1 || carRequests.Load() != 1 {
		t.Fatalf("plain=%d car=%d", plainRequests.Load(), carRequests.Load())
	}
}

func TestWarmHTTPUpstreamReaddDoesNotCascadeToCar(t *testing.T) {
	root, leaf := fileFixture(t, "upstream-no-car-cascade")
	fixture := frame(t, root.Cid(), root, leaf)
	var carRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			carRequests.Add(1)
			w.Header().Set("Content-Type", "application/vnd.ipld.car")
			_, _ = w.Write(fixture.Car)
			return
		}
		_, _ = w.Write([]byte("plain response with another layout"))
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	bs, lane, err := tr.fetch(context.Background(), root.Cid(), maxBytes, "pump", false)
	if err == nil || len(bs) != 0 || lane != "" {
		t.Fatalf("err=%v lane=%s blocks=%d", err, lane, len(bs))
	}
	if carRequests.Load() != 0 {
		t.Fatalf("car=%d", carRequests.Load())
	}
}

func TestWarmHTTPCarCandidate(t *testing.T) {
	root, leaf := fileFixture(t, "car-image")
	fixture := frame(t, root.Cid(), root, leaf)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Path != "/ipfs/"+root.Cid().String() || r.URL.Query().Get("format") != "car" || r.URL.Query().Get("dag-scope") != "all" {
			t.Error(r.URL.String())
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	bs, lane, err := testWarmHTTP(srv).fetch(context.Background(), root.Cid(), maxBytes, "", false)
	if err != nil || lane != "fallback-0-car" || len(bs) != 2 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestWarmHTTPCarPublishesBeforeBodyCompletes(t *testing.T) {
	root, leaf := fileFixture(t, "stream-car-image")
	fixture := frame(t, root.Cid(), root, leaf)
	split := bytes.Index(fixture.Car, root.RawData()) + len(root.RawData())
	if split <= len(root.RawData()) {
		t.Fatal("root block not found in CAR")
	}
	release := make(chan struct{})
	published := make(chan cid.Cid, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car[:split])
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-release
		_, _ = w.Write(fixture.Car[split:])
	}))
	defer srv.Close()
	type outcome struct {
		bs   []blocks.Block
		lane string
		err  error
	}
	answer := make(chan outcome, 1)
	go func() {
		bs, lane, err := testWarmHTTP(srv).fetch(context.Background(), root.Cid(), maxBytes, "", false, func(b blocks.Block) error {
			published <- b.Cid()
			return nil
		})
		answer <- outcome{bs: bs, lane: lane, err: err}
	}()
	select {
	case got := <-published:
		if !got.Equals(root.Cid()) {
			t.Fatalf("first published %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("root was not published before CAR completion")
	}
	close(release)
	out := <-answer
	if out.err != nil || out.lane != "fallback-0-car" || len(out.bs) != 2 {
		t.Fatalf("%v %s %d", out.err, out.lane, len(out.bs))
	}
}

func TestWarmHTTPCarRejectsWrongBlockHash(t *testing.T) {
	root, leaf := fileFixture(t, "car-image")
	wrongLeaf, err := blocks.NewBlockWithCid([]byte("wrong-car-image"), leaf.Cid())
	if err != nil {
		t.Fatal(err)
	}
	fixture := frame(t, root.Cid(), root, wrongLeaf)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	if bs, _, err := testWarmHTTP(srv).carOnlyFallback().fetch(context.Background(), root.Cid(), maxBytes, "", false); err == nil || len(bs) != 0 {
		t.Fatal("accepted CAR block with wrong bytes")
	}
}

func TestUnionHarvestIgnoresUnrelatedAndOutOfOrderBlocks(t *testing.T) {
	root, leaf := fileFixture(t, "union-image")
	stray := dag.NewRawNode([]byte("valid-but-unrelated"))
	u := newUnionHarvest(root.Cid(), maxBytes)
	u.note("http", stray)
	u.note("bitswap", leaf)
	u.note("http", root)
	select {
	case <-u.done:
	case <-time.After(time.Second):
		t.Fatal("union did not complete")
	}
	bs, peer := u.result()
	if len(bs) != 2 || peer != "union:bitswap+http" {
		t.Fatalf("len=%d peer=%s", len(bs), peer)
	}
}

func TestUnionHarvestLeavesSingleBlockDAGToTransportLane(t *testing.T) {
	prefix, err := dag.PrefixForCidVersion(1)
	if err != nil {
		t.Fatal(err)
	}
	node, err := unixFSFileLeaf([]byte("single-block"), prefix)
	if err != nil {
		t.Fatal(err)
	}
	block, err := blocks.NewBlockWithCid(node.RawData(), node.Cid())
	if err != nil {
		t.Fatal(err)
	}
	union := newUnionHarvest(block.Cid(), 1<<20)
	union.note("bitswap", block)
	select {
	case <-union.done:
		t.Fatal("single-block DAG bypassed transport validation")
	default:
	}
}

func TestUnionHarvestActivatesNestedBlocksInOrder(t *testing.T) {
	leaf := dag.NewRawNode([]byte("nested-union-leaf"))
	innerFS := unixfs.NewFSNode(unixfs.TFile)
	innerFS.AddBlockSize(uint64(len(leaf.RawData())))
	innerData, err := innerFS.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	inner := dag.NodeWithData(innerData)
	if err = inner.AddNodeLink("", leaf); err != nil {
		t.Fatal(err)
	}
	rootFS := unixfs.NewFSNode(unixfs.TFile)
	rootFS.AddBlockSize(uint64(len(leaf.RawData())))
	rootData, err := rootFS.GetBytes()
	if err != nil {
		t.Fatal(err)
	}
	root := dag.NodeWithData(rootData)
	if err = root.AddNodeLink("", inner); err != nil {
		t.Fatal(err)
	}
	u := newUnionHarvest(root.Cid(), maxBytes)
	u.note("bitswap", leaf)
	u.note("http", inner)
	select {
	case <-u.done:
		t.Fatal("union completed before root")
	default:
	}
	u.note("bitswap", root)
	select {
	case <-u.done:
	case <-time.After(time.Second):
		t.Fatal("nested union did not complete")
	}
	bs, _ := u.result()
	if len(bs) != 3 {
		t.Fatal(len(bs))
	}
}

func TestRaceTransportsUnionsPartialHTTPAndBitswapBlocks(t *testing.T) {
	parts := [][]byte{[]byte("first-union-part-0123456789"), []byte("second-union-part-0123456789")}
	root, fixtureNodes := fixtureDAG(t, parts...)
	links := root.Links()
	if len(links) != 2 {
		t.Fatal(len(links))
	}
	first := fixtureNodes.nodes[links[0].Cid]
	second := fixtureNodes.nodes[links[1].Cid]
	fixture := frame(t, root.Cid(), root, first, second)
	rootEnd := bytes.Index(fixture.Car, root.RawData()) + len(root.RawData())
	split := bytes.Index(fixture.Car[rootEnd:], first.RawData()) + rootEnd + len(first.RawData())
	if split <= rootEnd {
		t.Fatal("first leaf not found in CAR")
	}
	release := make(chan struct{})
	defer close(release)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car[:split])
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write(fixture.Car[split:])
	}))
	defer srv.Close()
	bit := func(ctx context.Context, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
		if err := publish(second); err != nil {
			return nil, "", err
		}
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
	var published atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now()
	bs, peer, err := raceTransports(ctx, testWarmHTTP(srv).carOnlyFallback(), "", false, root.Cid(), maxBytes, bit,
		func(blocks.Block) error { published.Add(1); return nil })
	if err != nil || peer != "union:bitswap+fallback-0-car" || len(bs) != 3 || published.Load() != 3 {
		t.Fatalf("err=%v peer=%s len=%d published=%d", err, peer, len(bs), published.Load())
	}
	if time.Since(started) > 700*time.Millisecond {
		t.Fatal("union waited for a complete transport lane")
	}
}

func TestWarmHTTPCarOutOfOrderChildWaitsForRoot(t *testing.T) {
	root, leaf := fileFixture(t, "out-of-order-car-image")
	fixture := frame(t, root.Cid(), leaf, root)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	var published []cid.Cid
	bs, lane, err := testWarmHTTP(srv).carOnlyFallback().fetch(context.Background(), root.Cid(), maxBytes, "", false, func(b blocks.Block) error {
		published = append(published, b.Cid())
		return nil
	})
	if err != nil || lane != "fallback-0-car" || len(bs) != 2 {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	if len(published) != 2 || !published[0].Equals(root.Cid()) || !published[1].Equals(leaf.Cid()) {
		t.Fatalf("published order %v", published)
	}
}

func TestWarmHTTPCarRejectsDeclaredOversizeBeforePublish(t *testing.T) {
	root := dag.NodeWithData(unixfs.FilePBData([]byte("tiny"), uint64(maxBytes+1)))
	fixture := frame(t, root.Cid(), root)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		_, _ = w.Write(fixture.Car)
	}))
	defer srv.Close()
	published := 0
	bs, _, err := testWarmHTTP(srv).carOnlyFallback().fetch(context.Background(), root.Cid(), maxBytes, "", false, func(blocks.Block) error {
		published++
		return nil
	})
	if err == nil || len(bs) != 0 || published != 0 {
		t.Fatalf("err=%v blocks=%d published=%d", err, len(bs), published)
	}
}

func TestWarmHTTPReaddCandidate(t *testing.T) {
	root, err := cid.Decode("QmY18i5AANrTbwnXtfJcAQJ5JA2rtFQN1qg9E9GMHYtTdc")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ipfs/"+root.String() {
			http.Error(w, "unexpected", 404)
			return
		}
		_, _ = w.Write([]byte("unit-test"))
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	published := 0
	bs, lane, err := tr.fetch(context.Background(), root, maxBytes, "pump", false, func(blocks.Block) error {
		published++
		return nil
	})
	if err != nil || lane != "upstream-readd" || len(bs) != 1 || !bs[0].Cid().Equals(root) || published != 0 {
		t.Fatalf("%v %s %d published=%d", err, lane, len(bs), published)
	}
}

func TestFetchLocalKuboRaw(t *testing.T) {
	body := []byte("local-raw")
	root := dag.NewRawNode(body).Cid()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v0/block/get" || r.URL.Query().Get("arg") != root.String() || r.URL.Query().Get("offline") != "true" {
			http.Error(w, "unexpected", 404)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	bs, lane, err := fetchLocalKubo(context.Background(), srv.Client(), srv.URL, root, len(body), nil)
	if err != nil || lane != "kubo-local" || len(bs) != 1 || !bytes.Equal(bs[0].RawData(), body) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestFetchLocalKuboMultiBlockV0(t *testing.T) {
	body := deterministicBody(600000, 8)
	root, want, err := importUnixFSBlocks(body, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v0/cat" || r.URL.Query().Get("arg") != root.String() || r.URL.Query().Get("offline") != "true" || r.URL.Query().Get("length") != strconv.Itoa(maxBytes+1) {
			http.Error(w, "unexpected", 404)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	bs, lane, err := fetchLocalKubo(context.Background(), srv.Client(), srv.URL, root, maxBytes, nil)
	if err != nil || lane != "kubo-local" || len(bs) != len(want) || !bs[len(bs)-1].Cid().Equals(root) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestFetchNetworkKuboOmitsOffline(t *testing.T) {
	body := []byte("network-raw")
	root := dag.NewRawNode(body).Cid()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v0/block/get" || r.URL.Query().Get("arg") != root.String() || r.URL.Query().Has("offline") {
			http.Error(w, "unexpected", 404)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	stats := newHTTPTransferStats()
	ctx := withHTTPTransferStats(context.Background(), stats)
	bs, lane, err := fetchNetworkKubo(ctx, srv.Client(), srv.URL, root, len(body), nil)
	if err != nil || lane != "kubo-network" || len(bs) != 1 || !bytes.Equal(bs[0].RawData(), body) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
	row := stats.Snapshot()["kubo-network"]
	if row.Requests != 1 || row.PayloadBytes != int64(len(body)) {
		t.Fatalf("%+v", row)
	}
}

func TestFetchLocalKuboMiss(t *testing.T) {
	root := dag.NewRawNode([]byte("missing")).Cid()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "missing", 500)
	}))
	defer srv.Close()
	if bs, _, err := fetchLocalKubo(context.Background(), srv.Client(), srv.URL, root, maxBytes, nil); err == nil || len(bs) != 0 {
		t.Fatalf("%v %d", err, len(bs))
	}
}

func TestWarmHTTPReaddDoesNotSpeculativelyPublishSingleChunk(t *testing.T) {
	body := []byte("small-v1")
	root, want, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	published := 0
	bs, _, err := tr.fetch(context.Background(), root, maxBytes, "pump", false, func(blocks.Block) error {
		published++
		return nil
	})
	if err != nil || len(bs) != len(want) || published != 0 {
		t.Fatalf("%v blocks=%d published=%d", err, len(bs), published)
	}
}

func TestRawLeafStreamMatchesFlatUnixFSImport(t *testing.T) {
	body := deterministicBody(600000, 1)
	prefix, err := dag.PrefixForCidVersion(1)
	if err != nil {
		t.Fatal(err)
	}
	stream := newUnixfsLeafStream(prefix, true, nil)
	stream.write(body)
	leaves := stream.finish()
	got, found, ok, err := assembleStreamedUnixFS(len(body), leaves, prefix)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	want, wantFound, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equals(want) || len(found) != len(wantFound) {
		t.Fatal(got, want, len(found), len(wantFound))
	}
}

func TestWarmHTTPReaddStreamsMultiBlockRawLeaves(t *testing.T) {
	body := deterministicBody(600000, 2)
	root, want, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	bs, lane, err := tr.fetch(context.Background(), root, maxBytes, "pump", false)
	if err != nil || lane != "upstream-readd" || len(bs) != len(want) || !bs[len(bs)-1].Cid().Equals(root) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestWarmHTTPReaddStreamsMultiBlockV0NonRawLeaves(t *testing.T) {
	body := deterministicBody(600000, 7)
	root, want, err := importUnixFSBlocks(body, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write(body[:300000])
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-release:
		case <-time.After(time.Second):
		}
		_, _ = w.Write(body[300000:])
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	published := make(chan cid.Cid, 4)
	type outcome struct {
		bs  []blocks.Block
		err error
	}
	answer := make(chan outcome, 1)
	go func() {
		bs, _, err := tr.fetch(context.Background(), root, maxBytes, "pump", false, func(b blocks.Block) error {
			published <- b.Cid()
			return nil
		})
		answer <- outcome{bs: bs, err: err}
	}()
	select {
	case got := <-published:
		if got.Type() != cid.DagProtobuf {
			t.Fatalf("first published non-leaf %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("v0 leaf was not published before body completion")
	}
	close(release)
	out := <-answer
	if out.err != nil || len(out.bs) != len(want) || !out.bs[len(out.bs)-1].Cid().Equals(root) {
		t.Fatalf("%v %d", out.err, len(out.bs))
	}
}

func TestWarmHTTPReaddPublishesLeavesBeforeBodyCompletes(t *testing.T) {
	body := deterministicBody(600000, 4)
	root, want, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write(body[:300000])
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-release:
		case <-time.After(time.Second):
		}
		_, _ = w.Write(body[300000:])
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	published := make(chan cid.Cid, 4)
	type outcome struct {
		bs  []blocks.Block
		err error
	}
	answer := make(chan outcome, 1)
	go func() {
		bs, _, err := tr.fetch(context.Background(), root, maxBytes, "pump", false, func(b blocks.Block) error {
			published <- b.Cid()
			return nil
		})
		answer <- outcome{bs: bs, err: err}
	}()
	select {
	case got := <-published:
		if got.Type() != cid.Raw {
			t.Fatalf("first published non-leaf %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("leaf was not published before body completion")
	}
	close(release)
	out := <-answer
	if out.err != nil || len(out.bs) != len(want) {
		t.Fatalf("%v %d", out.err, len(out.bs))
	}
}

func TestWarmHTTPReaddDoesNotSpeculativelyPublishSingleChunkV0(t *testing.T) {
	body := []byte("small-v0")
	root, want, err := importUnixFSBlocks(body, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	published := 0
	bs, _, err := tr.fetch(context.Background(), root, maxBytes, "pump", false, func(blocks.Block) error {
		published++
		return nil
	})
	if err != nil || len(bs) != len(want) || published != 0 {
		t.Fatalf("%v blocks=%d published=%d", err, len(bs), published)
	}
}

func TestPipelineAccountsVerifiedDAGAfterReaddFallback(t *testing.T) {
	body := deterministicBody(600000, 6)
	root, want, err := importUnixFSBlocks(body, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	f := &flight{ready: make(chan struct{}), started: time.Now()}
	f.pipeline(context.Background(), root, func(publish func(blocks.Block) error) ([]blocks.Block, string, error) {
		bs, lane, err := tr.fetch(context.Background(), root, maxBytes, "pump", false, publish)
		if err == nil {
			for _, b := range bs {
				if err = publish(b); err != nil {
					break
				}
			}
		}
		return bs, lane, err
	}, func(context.Context, blocks.Block) error { return nil })
	var verifiedBytes int64
	for _, b := range want {
		verifiedBytes += int64(len(b.RawData()))
	}
	if f.err != nil || f.writeErr != nil || f.bytes.Load() != verifiedBytes {
		t.Fatalf("%v/%v bytes=%d want=%d", f.err, f.writeErr, f.bytes.Load(), verifiedBytes)
	}
	if len(f.blocks) != len(want) {
		t.Fatalf("blocks=%d want=%d", len(f.blocks), len(want))
	}
	for _, b := range f.blocks {
		if want[b.Cid()] == nil {
			t.Fatalf("speculative block retained %s", b.Cid())
		}
	}
}

func TestWarmHTTPReaddDoesNotPublishPastLimit(t *testing.T) {
	root, _, err := importUnixFSBlocks([]byte("small-v1"), 1, true)
	if err != nil {
		t.Fatal(err)
	}
	limit := 300000
	body := deterministicBody(limit+200000, 5)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	publishedBytes := 0
	_, _, err = tr.fetch(context.Background(), root, limit, "pump", false, func(b blocks.Block) error {
		publishedBytes += len(b.RawData())
		return nil
	})
	if err == nil || publishedBytes > limit {
		t.Fatalf("%v published=%d limit=%d", err, publishedBytes, limit)
	}
}

func TestWarmHTTPReaddFallsBackToNonRawLeaves(t *testing.T) {
	body := deterministicBody(600000, 3)
	root, want, err := importUnixFSBlocks(body, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	tr := testWarmHTTP(srv)
	tr.upstreams["pump"] = srv.URL
	tr.fallbacks = nil
	bs, lane, err := tr.fetch(context.Background(), root, maxBytes, "pump", false)
	if err != nil || lane != "upstream-readd" || len(bs) != len(want) || !bs[len(bs)-1].Cid().Equals(root) {
		t.Fatalf("%v %s %d", err, lane, len(bs))
	}
}

func TestImportUnixFSMatchesKuboSmallFileV0(t *testing.T) {
	body := []byte(`{"image":"ipfs://x"}`)
	want, err := cid.Decode("QmWwi4LHcyayfnNUNYvLt4fe8K4cz5FUu6X2q3afdV9Rwd")
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := importUnixFSBlocks(body, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equals(want) || len(found) != 1 || !found[want].Cid().Equals(want) {
		t.Fatal(got, len(found))
	}
}

func TestImportUnixFSMatchesKuboMultiBlockV1RawLeaves(t *testing.T) {
	body := make([]byte, 600000)
	for i := range body {
		body[i] = byte((i*31 + i/17) % 256)
	}
	want, err := cid.Decode("bafybeifg4wgkr7kd6ukff3ubap4nhf72ofajjpqjs45tqtlyn2vhmd55da")
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equals(want) || len(found) != 4 {
		t.Fatal(got, len(found))
	}
	ordered, err := validateLimit(want, found, maxBytes)
	if err != nil || len(ordered) != 4 || !ordered[len(ordered)-1].Cid().Equals(want) {
		t.Fatal(err, len(ordered))
	}
}

func TestImportUnixFSMatchesKuboMultiBlockNonRawLeaves(t *testing.T) {
	body := make([]byte, 600000)
	for i := range body {
		body[i] = byte((i*31 + i/17) % 256)
	}
	for _, test := range []struct {
		name    string
		version int
		want    string
	}{
		{name: "v0", version: 0, want: "QmWMnXN5JujfVznc2Z2JAY29X9F1beidocb6oy3Ldp4gwE"},
		{name: "v1", version: 1, want: "bafybeibj5w2cofj2c5hg4e7zhk276jv2qu6cmgfafmu7hzqefk7mfpxzsm"},
	} {
		t.Run(test.name, func(t *testing.T) {
			want, err := cid.Decode(test.want)
			if err != nil {
				t.Fatal(err)
			}
			got, found, err := importUnixFSBlocks(body, test.version, false)
			if err != nil {
				t.Fatal(err)
			}
			if !got.Equals(want) || len(found) != 4 {
				t.Fatal(got, len(found))
			}
		})
	}
}

func TestImportUnixFSCopiesRepeatedRawLeaves(t *testing.T) {
	chunkA := bytes.Repeat([]byte{7}, int(chunker.DefaultBlockSize))
	chunkB := bytes.Repeat([]byte{9}, 1024)
	body := append(append(append([]byte(nil), chunkA...), chunkA...), chunkB...)
	_, found, err := importUnixFSBlocks(body, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 3 {
		t.Fatalf("expected root plus two distinct leaves, got %d", len(found))
	}
	for c, b := range found {
		if c.Type() == cid.Raw && cap(b.RawData()) != len(b.RawData()) {
			t.Fatalf("raw leaf retains original body backing array: len=%d cap=%d", len(b.RawData()), cap(b.RawData()))
		}
	}
}

func TestRaceTransportsUsesHTTPWhenBitswapStalls(t *testing.T) {
	b := dag.NewRawNode([]byte("fast-http"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(b.RawData()) }))
	defer srv.Close()
	published := 0
	bit := func(ctx context.Context, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(time.Second):
			return nil, "", errors.New("slow bitswap")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	bs, peer, err := raceTransports(ctx, testWarmHTTP(srv), "", false, b.Cid(), len(b.RawData()), bit,
		func(blocks.Block) error { published++; return nil })
	if err != nil || peer != "http:fallback-0-raw" || len(bs) != 1 || published != 1 {
		t.Fatalf("%v %s %d published=%d", err, peer, len(bs), published)
	}
}

func TestRaceTransportsLocalLaneWinsBeforeSlowBitswap(t *testing.T) {
	b := dag.NewRawNode([]byte("local-fast"))
	published := 0
	bit := func(ctx context.Context, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(time.Second):
			return nil, "", errors.New("slow bitswap")
		}
	}
	local := func(ctx context.Context, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
		if err := publish(b); err != nil {
			return nil, "", err
		}
		return []blocks.Block{b}, "kubo-local", nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	bs, peer, err := raceTransports(ctx, nil, "", false, b.Cid(), len(b.RawData()), bit,
		func(blocks.Block) error { published++; return nil }, local)
	if err != nil || peer != "kubo-local" || len(bs) != 1 || published != 1 {
		t.Fatalf("%v %s %d published=%d", err, peer, len(bs), published)
	}
}

func TestWarmHTTPRejectsBadHash(t *testing.T) {
	b := dag.NewRawNode([]byte("expected"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("wrong")) }))
	defer srv.Close()
	if bs, _, err := testWarmHTTP(srv).fetch(context.Background(), b.Cid(), len(b.RawData()), "", false); err == nil || len(bs) != 0 {
		t.Fatal("accepted wrong bytes")
	}
}

func TestTaskUpstreamValidation(t *testing.T) {
	p := testPool()
	key := dag.NewRawNode([]byte("upstream")).Cid()
	run := func(f *flight) { f.count = 1 }
	handler := p.tasks(func(downloadSpec) func(*flight) { return run }, maxBytes)
	for _, upstream := range []string{"pump", "flap"} {
		w := httptest.NewRecorder()
		body := fmt.Sprintf(`{"cid":%q,"kind":"image","source":"solana","priority":"confirmed","upstream":%q}`, key.String(), upstream)
		handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
		if w.Code != 200 {
			t.Fatal(upstream, w.Code)
		}
	}
	w := httptest.NewRecorder()
	body := fmt.Sprintf(`{"cid":%q,"kind":"metadata","source":"platform","priority":"speculative","upstream":"flap"}`, key.String())
	handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
	if w.Code != 200 {
		t.Fatal("platform upstream", w.Code)
	}
	for _, body := range []string{
		fmt.Sprintf(`{"cid":%q,"kind":"image","source":"solana","priority":"confirmed","upstream":"https://evil.example"}`, key.String()),
		fmt.Sprintf(`{"cid":%q,"kind":"image","source":"ipni","priority":"speculative","upstream":"pump"}`, key.String()),
	} {
		w := httptest.NewRecorder()
		handler(w, httptest.NewRequest("POST", "/v1/tasks", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}

func TestWarmHTTPRaceConfigFromEnv(t *testing.T) {
	t.Setenv("IPFS_FALLBACK_GATEWAYS", "https://one.example,https://two.example,https://one.example")
	t.Setenv("ENGINE_PUMP_GATEWAY", "https://pump.example")
	t.Setenv("ENGINE_FLAP_GATEWAY", "")
	r, err := warmHTTPRaceFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if len(r.fallbacks) != 2 || r.upstreams["pump"] != "https://pump.example" {
		t.Fatal(r.fallbacks, r.upstreams)
	}
	if _, ok := r.upstreams["flap"]; ok {
		t.Fatal("empty upstream not disabled")
	}
	t.Setenv("IPFS_FALLBACK_GATEWAYS", "")
	r, err = warmHTTPRaceFromEnv()
	if err != nil || len(r.fallbacks) != 0 {
		t.Fatal(err, r.fallbacks)
	}
	t.Setenv("IPFS_FALLBACK_GATEWAYS", "http://user@example.invalid")
	if _, err = warmHTTPRaceFromEnv(); err == nil {
		t.Fatal("accepted invalid gateway")
	}
}

func TestWarmHTTPCandidateModes(t *testing.T) {
	root, _ := fileFixture(t, "modes")
	raw := dag.NewRawNode([]byte("raw"))
	tr := &warmHTTPRace{upstreams: map[string]string{"pump": "https://pump.example", "flap": "https://flap.example"}, fallbacks: []string{"https://fallback.example"}}
	got := tr.candidates(root.Cid(), "pump", false)
	if len(got) != 2 || got[0].name != "upstream" || got[0].mode != "readd" || got[1].mode != "readd" {
		t.Fatal(got)
	}
	got = tr.candidates(raw.Cid(), "pump", false)
	if len(got) != 2 || got[0].mode != "raw" || got[1].mode != "raw" {
		t.Fatal(got)
	}
	got = tr.candidates(root.Cid(), "", false)
	if len(got) != 1 || got[0].name != "fallback-0" || got[0].mode != "readd" {
		t.Fatal(got)
	}
	got = tr.candidates(root.Cid(), "", true)
	if len(got) != 3 || got[0].name != "upstream-pump" || got[1].name != "upstream-flap" || got[2].name != "fallback-0" {
		t.Fatal(got)
	}
	for _, candidate := range got[:2] {
		if candidate.mode != "readd" {
			t.Fatal(got)
		}
	}
	tr = &warmHTTPRace{upstreams: map[string]string{"pump": "https://shared.example"}, fallbacks: []string{"https://shared.example"}}
	got = tr.candidates(root.Cid(), "pump", false)
	if len(got) != 1 || got[0].mode != "readd" || !got[0].carFallback {
		t.Fatal(got)
	}
	got = tr.carOnlyFallback().candidates(root.Cid(), "", false)
	if len(got) != 1 || got[0].mode != "car" {
		t.Fatal(got)
	}
	got = tr.readdCarFallback().candidates(root.Cid(), "", false)
	if len(got) != 2 || got[0].mode != "readd" || got[1].mode != "car" || got[0].carFallback || got[1].carFallback {
		t.Fatal(got)
	}
}
