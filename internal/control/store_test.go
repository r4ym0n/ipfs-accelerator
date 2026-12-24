package control

import (
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.sqlite"), 10000, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestStoreImageAndTokenRoundtrip(t *testing.T) {
	s := openTestStore(t)
	cand := Candidate{Source: "test", Chain: "solana", Token: "mint", Key: "mint", Symbol: "SYM", ImageRef: "ipfs://cid"}
	if err := s.ImageDone("cid", "ok", "cid", 123, "", "ipfs://cid"); err != nil {
		t.Fatal(err)
	}
	ready := int64(42)
	if err := s.TokenDone(cand, "cid", "ok", "cid", "ipfs://cid", "meta", "ok", &ready); err != nil {
		t.Fatal(err)
	}
	row, ok, err := s.TokenGet("solana", "MINT")
	if err != nil || !ok {
		t.Fatalf("TokenGet ok=%v err=%v", ok, err)
	}
	if row.CID != "cid" || row.Status != "ok" || row.Symbol != "SYM" {
		t.Fatalf("unexpected row: %+v", row)
	}
	if row.MetaCID == nil || *row.MetaCID != "meta" || row.MetaStatus == nil || *row.MetaStatus != "ok" {
		t.Fatalf("missing metadata columns: %+v", row)
	}
	if row.ReadyMS == nil || *row.ReadyMS != 42 {
		t.Fatalf("missing ready_ms: %+v", row)
	}
	img, ok, err := s.ImageRow("cid")
	if err != nil || !ok || img.Status != "ok" || img.Bytes != 123 {
		t.Fatalf("unexpected image row=%+v ok=%v err=%v", img, ok, err)
	}
	recent, err := s.RecentImages(1)
	if err != nil || len(recent) != 1 || recent[0].CID != "cid" {
		t.Fatalf("unexpected recent=%+v err=%v", recent, err)
	}
}

func TestCandidateSeenDedupe(t *testing.T) {
	s := openTestStore(t)
	seen, err := s.CandidateSeen("a:1")
	if err != nil || seen {
		t.Fatalf("first seen=%v err=%v", seen, err)
	}
	seen, err = s.CandidateSeen("a:1")
	if err != nil || !seen {
		t.Fatalf("second seen=%v err=%v", seen, err)
	}
}

func TestMetadataParseCacheLRUAndDisable(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(filepath.Join(dir, "state.sqlite"), 1, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if ok, _ := s.MetadataCached("a", "cid-a", "ipfs://a"); !ok {
		t.Fatal("cache a rejected")
	}
	time.Sleep(time.Millisecond)
	if ok, _ := s.MetadataCached("b", "cid-b", "ipfs://b"); !ok {
		t.Fatal("cache b rejected")
	}
	if got, _ := s.MetadataImage("a"); got != "" {
		t.Fatalf("evicted a returned %q", got)
	}
	if got, _ := s.MetadataImage("b"); got != "ipfs://b" {
		t.Fatalf("cache b returned %q", got)
	}
	disabled, err := OpenStore(filepath.Join(dir, "disabled.sqlite"), 0, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer disabled.Close()
	if ok, _ := disabled.MetadataCached("a", "cid-a", "ipfs://a"); ok {
		t.Fatal("disabled cache accepted row")
	}
	if got, _ := disabled.MetadataImage("a"); got != "" {
		t.Fatalf("disabled cache returned %q", got)
	}
}

func TestCrossSourceAdmissionDedupeAndTakeover(t *testing.T) {
	s := openTestStore(t)
	q := make(chan Candidate, 4)
	a := Candidate{Source: "shrine-bnb", Chain: "bsc", Token: "0xabc", Key: "0xABC", Symbol: "S", MetadataRef: "cid", EventKey: "tx1", SeenMS: 1000}
	b := Candidate{Source: "bsc-flap", Chain: "bsc", Token: "0xabc", Key: "0xabc", Symbol: "S", MetadataRef: "cid", EventKey: "tx1:0x1", SeenMS: 1150}
	first, err := s.Admission(q, a, "")
	if err != nil || !first.Accepted || first.Reason != "first" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	dup, err := s.Admission(q, b, "")
	if err != nil {
		t.Fatal(err)
	}
	if dup.Accepted || dup.Reason != "duplicate_token" || dup.FirstSource != "shrine-bnb" || dup.LagMS != 150 {
		t.Fatalf("unexpected duplicate admission: %+v", dup)
	}
	if len(q) != 1 {
		t.Fatalf("queue len %d", len(q))
	}
	queued := <-q
	if queued.SeenMS != 1000 || queued.QueuedNS == 0 {
		t.Fatalf("bad queued candidate: %+v", queued)
	}
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.Counters["token_first_shrine-bnb"] != 1 || snap.Counters["token_dup_bsc-flap"] != 1 {
		t.Fatalf("bad race counters: %+v", snap.Counters)
	}
	if err := s.TokenDone(a, "meta:0xabc", "failed", "", "", "", "", nil); err != nil {
		t.Fatal(err)
	}
	c := Candidate{Source: "bsc-flap", Chain: "bsc", Token: "0xabc", Key: "0xabc", Symbol: "S", MetadataRef: "cid", EventKey: "tx1:0x2", SeenMS: 1200}
	takeover, err := s.Admission(q, c, "")
	if err != nil || !takeover.Accepted || takeover.Reason != "takeover" {
		t.Fatalf("takeover=%+v err=%v", takeover, err)
	}
}

func TestDuplicateEventDoesNotRequeue(t *testing.T) {
	s := openTestStore(t)
	q := make(chan Candidate, 2)
	cand := Candidate{Source: "pumpdev", Chain: "solana", Token: "mint", Key: "mint", EventKey: "sig1", SeenMS: 1}
	if a, err := s.Admission(q, cand, ""); err != nil || !a.Accepted {
		t.Fatalf("first=%+v err=%v", a, err)
	}
	dup, err := s.Admission(q, cand, "")
	if err != nil {
		t.Fatal(err)
	}
	if dup.Accepted || dup.Reason != "duplicate_event" || len(q) != 1 {
		t.Fatalf("dup=%+v queue=%d", dup, len(q))
	}
	snap, _ := s.Snapshot()
	if snap.Counters["feed_duplicate"] != 1 {
		t.Fatalf("missing duplicate counter: %+v", snap.Counters)
	}
}

func TestQueueFullRollsBackAdmissionTransaction(t *testing.T) {
	s := openTestStore(t)
	q := make(chan Candidate, 1)
	q <- Candidate{Source: "occupied"}
	cand := Candidate{Source: "pumpdev", Chain: "solana", Token: "mint", Key: "mint", EventKey: "sig1", SeenMS: 1}
	a, err := s.Admission(q, cand, "")
	if err != nil {
		t.Fatal(err)
	}
	if a.Accepted || a.Reason != "queue_full" {
		t.Fatalf("admission=%+v", a)
	}
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.Candidates != 0 || snap.Counters["feed_mints"] != 0 || snap.Counters["queue_dropped"] != 1 {
		t.Fatalf("rollback leaked rows: snap=%+v", snap)
	}
	first, source, _, err := s.TokenFirstSeen("solana", "mint", "check", 2)
	if err != nil || !first || source != "check" {
		t.Fatalf("token ownership leaked: first=%v source=%q err=%v", first, source, err)
	}
}

func TestStoreRowsPersistAcrossOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.sqlite")
	s, err := OpenStore(path, 10, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ImageDone("cid", "ok", "cid", 1, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(path, 10, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	row, ok, err := reopened.ImageRow("cid")
	if err != nil || !ok || row.Status != "ok" {
		t.Fatalf("row=%+v ok=%v err=%v", row, ok, err)
	}
}
