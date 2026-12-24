package control

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	cidlib "github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
)

const (
	testMetaCID  = "bafkreiaewmxkwvkab7ef6fmmojianmz4yawo6sip33bnnl7y2wtk2fclp4"
	testImageCID = "bafkreiafbz2mckys6fnnllcj3bepycoyevx62dngkw5yf7akmli4tsdekq"
)

var pngBody = append([]byte("\x89PNG\r\n\x1a\n"), []byte("fake-image-data")...)

type fakeTransport struct {
	present       map[string]bool
	reads         map[string]ReadResult
	warmCalls     []WarmRequest
	pinCalls      []pinCall
	pinStates     map[string]PinReceipt
	fetchIPFS     map[string]ReadResult
	fetchURLs     map[string]ReadResult
	resolveChild  map[string]string
	resolveDirs   map[string][]string
	catBodies     map[string][]byte
	pinLocalCalls []string
	warmErr       map[string]error
	fetchIPFSCall []string
	added         [][]byte
	addCID        string
}

type pinCall struct {
	cid     string
	timeout time.Duration
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		present:      map[string]bool{},
		reads:        map[string]ReadResult{},
		pinStates:    map[string]PinReceipt{},
		fetchIPFS:    map[string]ReadResult{},
		fetchURLs:    map[string]ReadResult{},
		resolveChild: map[string]string{},
		resolveDirs:  map[string][]string{},
		catBodies:    map[string][]byte{},
		warmErr:      map[string]error{},
		addCID:       testImageCID,
	}
}

func (f *fakeTransport) Warm(_ context.Context, req WarmRequest) (WarmReceipt, error) {
	f.warmCalls = append(f.warmCalls, req)
	if err := f.warmErr[req.CID]; err != nil {
		return WarmReceipt{}, err
	}
	f.present[req.CID] = true
	return WarmReceipt{CID: req.CID, State: "started", PinPending: true, FetchMS: 3, TotalMS: 4}, nil
}

func (f *fakeTransport) Pin(_ context.Context, c string, timeout time.Duration) (PinReceipt, error) {
	f.pinCalls = append(f.pinCalls, pinCall{cid: c, timeout: timeout})
	if row, ok := f.pinStates[c]; ok {
		return row, nil
	}
	return PinReceipt{CID: c, State: "ok"}, nil
}

func (f *fakeTransport) Present(_ context.Context, c string) (bool, error) {
	return f.present[c], nil
}

func (f *fakeTransport) BlockSize(_ context.Context, c string) (int64, error) {
	if f.present[c] {
		return 128, nil
	}
	return 0, errors.New("block missing")
}

func readKey(cid, path string) string { return cid + path }

func (f *fakeTransport) Read(_ context.Context, c, path string, _ int) (ReadResult, error) {
	if row, ok := f.reads[readKey(c, path)]; ok {
		return row, nil
	}
	return ReadResult{Status: 404}, nil
}

func (f *fakeTransport) FetchIPFS(_ context.Context, ref, _ string, _ int) (ReadResult, error) {
	f.fetchIPFSCall = append(f.fetchIPFSCall, ref)
	if row, ok := f.fetchIPFS[ref]; ok {
		return row, nil
	}
	return ReadResult{Status: 404}, nil
}

func (f *fakeTransport) ResolvePath(_ context.Context, ref string) ([]string, string, error) {
	child, ok := f.resolveChild[ref]
	if !ok {
		return nil, "", errors.New("resolve missing")
	}
	return f.resolveDirs[ref], child, nil
}

func (f *fakeTransport) Cat(_ context.Context, arg string, _ int) ([]byte, error) {
	if body, ok := f.catBodies[arg]; ok {
		return body, nil
	}
	return nil, errors.New("cat missing")
}

func (f *fakeTransport) PinLocal(_ context.Context, c string, recursive bool, _ time.Duration) error {
	f.pinLocalCalls = append(f.pinLocalCalls, fmt.Sprintf("%s:%v", c, recursive))
	return nil
}

func (f *fakeTransport) FetchURL(_ context.Context, url string, _ int) (ReadResult, error) {
	if row, ok := f.fetchURLs[url]; ok {
		return row, nil
	}
	return ReadResult{Status: 404}, nil
}

func (f *fakeTransport) Add(_ context.Context, body []byte, _ string) (string, error) {
	copyBody := append([]byte(nil), body...)
	f.added = append(f.added, copyBody)
	return f.addCID, nil
}

func newProcessorTest(t *testing.T) (*Store, *fakeTransport, *Processor) {
	t.Helper()
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.sqlite"), 100, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	transport := newFakeTransport()
	return store, transport, NewProcessor(store, transport, ProcessorConfig{})
}

func bscCandidate() Candidate {
	return Candidate{Source: "bsc-flap", Chain: "bsc", Token: "0xabc", Key: "0xabc", Symbol: "SYM",
		MetadataRef: "ipfs://" + testMetaCID, UpstreamGateway: "https://flap.mypinata.cloud", SeenMS: nowMS() - 10}
}

func TestProcessRootMetadataAndImage(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	meta := fmt.Sprintf(`{"image":"ipfs://%s"}`, testImageCID)
	transport.reads[testMetaCID] = ReadResult{Status: 200, Body: []byte(meta), ContentType: "application/json"}
	transport.reads[testImageCID] = ReadResult{Status: 200, Body: pngBody, ContentType: "image/png"}
	cand := bscCandidate()
	ok, err := proc.Process(context.Background(), cand)
	if err != nil || !ok {
		t.Fatalf("process ok=%v err=%v trace=%v", ok, err, proc.Trace)
	}
	if len(transport.warmCalls) != 2 {
		t.Fatalf("warm calls=%+v", transport.warmCalls)
	}
	if transport.warmCalls[0].Kind != "metadata" || transport.warmCalls[0].Priority != "confirmed" ||
		transport.warmCalls[0].Source != "bsc" || transport.warmCalls[0].Upstream != "flap" {
		t.Fatalf("bad metadata warm: %+v", transport.warmCalls[0])
	}
	if transport.warmCalls[1].Kind != "image" || transport.warmCalls[1].CID != testImageCID {
		t.Fatalf("bad image warm: %+v", transport.warmCalls[1])
	}
	row, found, err := store.TokenGet("bsc", "0xABC")
	if err != nil || !found {
		t.Fatalf("token found=%v err=%v", found, err)
	}
	if row.Status != "ok" || row.CID != testImageCID || row.MetaCID == nil || *row.MetaCID != testMetaCID ||
		row.MetaStatus == nil || *row.MetaStatus != "ok" || row.ReadyMS == nil {
		t.Fatalf("bad token row: %+v", row)
	}
	snap, _ := store.Snapshot()
	if snap.Counters["metadata_parse_cache_store"] != 1 || snap.Counters["meta_pin_ok"] != 1 ||
		snap.Counters["direct_written"] != 2 {
		t.Fatalf("bad counters: %+v", snap.Counters)
	}
}

func TestMetadataParseCacheHitSkipsMetadataWarm(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	if ok, err := store.MetadataCached(CIDIdentityKey(testMetaCID), testMetaCID, "ipfs://"+testImageCID); err != nil || !ok {
		t.Fatalf("cache store ok=%v err=%v", ok, err)
	}
	transport.reads[testImageCID] = ReadResult{Status: 200, Body: pngBody, ContentType: "image/png"}
	ok, err := proc.Process(context.Background(), bscCandidate())
	if err != nil || !ok {
		t.Fatalf("process ok=%v err=%v", ok, err)
	}
	if len(transport.warmCalls) != 1 || transport.warmCalls[0].CID != testImageCID {
		t.Fatalf("unexpected warm calls: %+v", transport.warmCalls)
	}
	if proc.Trace["meta_via"] != "parse_cache" || proc.Trace["meta_status"] != "ok" {
		t.Fatalf("bad trace: %+v", proc.Trace)
	}
	snap, _ := store.Snapshot()
	if snap.Counters["metadata_parse_cache_hit"] != 1 {
		t.Fatalf("missing cache hit counter: %+v", snap.Counters)
	}
}

func TestMetadataWarmFailureMarksRetryable(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	transport.warmErr[testMetaCID] = errors.New("direct miss")
	ok, err := proc.Process(context.Background(), bscCandidate())
	if err != nil {
		t.Fatal(err)
	}
	if ok || proc.Trace["retryable"] != true {
		t.Fatalf("ok=%v trace=%v", ok, proc.Trace)
	}
	row, found, _ := store.TokenGet("bsc", "0xabc")
	if !found || row.Status != "failed" {
		t.Fatalf("row=%+v found=%v", row, found)
	}
	snap, _ := store.Snapshot()
	if snap.Counters["metadata_failed"] != 1 || snap.Counters["meta_pin_failed"] != 1 {
		t.Fatalf("bad counters: %+v", snap.Counters)
	}
}

func TestImageDedupUsesExistingLocalContent(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	key := ImageKey("ipfs://" + testImageCID)
	if err := store.ImageDone(key, "ok", testImageCID, 99, "", "ipfs://"+testImageCID); err != nil {
		t.Fatal(err)
	}
	transport.present[testImageCID] = true
	cand := bscCandidate()
	cand.MetadataRef = ""
	cand.ImageRef = "ipfs://" + testImageCID
	ok, err := proc.Process(context.Background(), cand)
	if err != nil || !ok {
		t.Fatalf("process ok=%v err=%v", ok, err)
	}
	if len(transport.warmCalls) != 0 {
		t.Fatalf("dedup unexpectedly warmed: %+v", transport.warmCalls)
	}
	snap, _ := store.Snapshot()
	if snap.Counters["images_dedup_hit"] != 1 {
		t.Fatalf("missing dedup counter: %+v", snap.Counters)
	}
}

func TestCIDImageRejectsNonImage(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	transport.reads[testImageCID] = ReadResult{Status: 200, Body: []byte("not an image"), ContentType: "text/plain"}
	cand := bscCandidate()
	cand.MetadataRef = ""
	cand.ImageRef = "ipfs://" + testImageCID
	ok, err := proc.Process(context.Background(), cand)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("non-image accepted")
	}
	row, found, _ := store.TokenGet("bsc", "0xabc")
	if !found || row.Status != "failed" {
		t.Fatalf("row=%+v found=%v", row, found)
	}
	image, found, _ := store.ImageRow(ImageKey(cand.ImageRef))
	if !found || image.Error != "not_image" {
		t.Fatalf("image row=%+v found=%v", image, found)
	}
}

func TestPathImageUsesUnixFSResolution(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	rootCID := "QmPyiCR3tqeWxco6Ks6yHVWwgFtVXtBePnvqt2hiSpbVWB"
	ref := "ipfs://" + rootCID + "/dir/icon.png"
	childMH, err := mh.Sum(pngBody, mh.SHA2_256, -1)
	if err != nil {
		t.Fatal(err)
	}
	child := cidlib.NewCidV1(cidlib.Raw, childMH).String()
	transport.resolveChild[ref] = child
	transport.resolveDirs[ref] = []string{rootCID}
	transport.catBodies["/ipfs/"+rootCID+"/dir/icon.png"] = pngBody
	cand := bscCandidate()
	cand.MetadataRef = ""
	cand.ImageRef = ref
	ok, err := proc.Process(context.Background(), cand)
	if err != nil || !ok {
		t.Fatalf("process ok=%v err=%v trace=%v", ok, err, proc.Trace)
	}
	if proc.Trace["image_via"] != "unixfs_path" {
		t.Fatalf("bad trace: %+v", proc.Trace)
	}
	if len(transport.warmCalls) != 1 || transport.warmCalls[0].CID != child {
		t.Fatalf("child was not warmed: %+v", transport.warmCalls)
	}
	if len(transport.pinLocalCalls) == 0 {
		t.Fatal("missing local pin calls")
	}
	row, found, _ := store.TokenGet("bsc", "0xabc")
	if !found || row.Status != "ok" || row.CID != rootCID {
		t.Fatalf("row=%+v found=%v", row, found)
	}
	snap, _ := store.Snapshot()
	if snap.Counters["unixfs_path_ready"] != 1 {
		t.Fatalf("missing unixfs counter: %+v", snap.Counters)
	}
}

func TestHTTPSImageAddedToIPFS(t *testing.T) {
	store, transport, proc := newProcessorTest(t)
	url := "https://cdn.example.com/logo.png"
	transport.fetchURLs[url] = ReadResult{Status: 200, Body: pngBody, ContentType: "image/png"}
	cand := bscCandidate()
	cand.MetadataRef = ""
	cand.ImageRef = url
	ok, err := proc.Process(context.Background(), cand)
	if err != nil || !ok {
		t.Fatalf("process ok=%v err=%v", ok, err)
	}
	if len(transport.added) != 1 {
		t.Fatalf("missing ipfs add")
	}
	row, found, _ := store.TokenGet("bsc", "0xabc")
	if !found || row.CID != testImageCID || row.Status != "ok" {
		t.Fatalf("row=%+v found=%v", row, found)
	}
}

func TestRetryDelaySchedule(t *testing.T) {
	fast := []time.Duration{500 * time.Millisecond, time.Second}
	if got, ok := RetryDelay(fast, 15*time.Second, 2, 1, true); !ok || got != 500*time.Millisecond {
		t.Fatalf("first fast=%v %v", got, ok)
	}
	if got, ok := RetryDelay(fast, 15*time.Second, 2, 3, true); !ok || got != 15*time.Second {
		t.Fatalf("first slow=%v %v", got, ok)
	}
	if got, ok := RetryDelay(fast, 15*time.Second, 2, 4, true); !ok || got != 30*time.Second {
		t.Fatalf("second slow=%v %v", got, ok)
	}
	if _, ok := RetryDelay(fast, 15*time.Second, 2, 5, true); ok {
		t.Fatal("retry should be exhausted")
	}
	if got, ok := RetryDelay(fast, 15*time.Second, 2, 1, false); !ok || got != 15*time.Second {
		t.Fatalf("non-retryable first slow=%v %v", got, ok)
	}
}

func TestWorkerSchedulesFastRetry(t *testing.T) {
	store, transport, _ := newProcessorTest(t)
	transport.warmErr[testImageCID] = errors.New("direct miss")
	q := make(chan Candidate, 4)
	cand := bscCandidate()
	cand.MetadataRef = ""
	cand.ImageRef = "ipfs://" + testImageCID
	q <- cand
	ctx, cancel := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		Worker(ctx, q, store, transport, ProcessorConfig{}, RetryConfig{
			Fast: []time.Duration{time.Millisecond}, Delay: 15 * time.Second, Max: 0,
		})
	}()
	deadline := time.Now().Add(2 * time.Second)
	scheduled := false
	for time.Now().Before(deadline) {
		snap, err := store.Snapshot()
		if err == nil && snap.Counters["retries_scheduled"] == 1 {
			scheduled = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !scheduled {
		snap, _ := store.Snapshot()
		t.Fatalf("retry was not scheduled: %+v", snap.Counters)
	}
	cancel()
	select {
	case <-workerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop")
	}
}
