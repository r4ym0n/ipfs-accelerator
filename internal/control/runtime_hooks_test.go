package control

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

type earlyTestTransport struct {
	*fakeTransport
	warmStarted chan WarmRequest
}

func (f *earlyTestTransport) Warm(ctx context.Context, req WarmRequest) (WarmReceipt, error) {
	if f.warmStarted != nil {
		f.warmStarted <- req
	}
	return f.fakeTransport.Warm(ctx, req)
}

func TestEarlyRootsOfferMetadata(t *testing.T) {
	fake := &earlyTestTransport{fakeTransport: newFakeTransport(), warmStarted: make(chan WarmRequest, 2)}
	early := NewEarlyRoots(fake, "solana")
	if !early.Offer(testMetaCID, true) {
		t.Fatal("metadata offer rejected")
	}
	select {
	case req := <-fake.warmStarted:
		if req.CID != testMetaCID || req.Kind != "metadata" || req.Priority != "speculative" || req.MaxBytes != 1<<20 {
			t.Fatalf("request=%+v", req)
		}
	case <-time.After(time.Second):
		t.Fatal("warm did not start")
	}
}

func TestLogoFeedOffer(t *testing.T) {
	paths := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		w.WriteHeader(200)
	}))
	defer server.Close()
	portText := strings.TrimPrefix(server.URL, "http://127.0.0.1:")
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	feed, err := NewLogoFeed(port, "")
	if err != nil {
		t.Fatal(err)
	}
	if !feed.Offer(testImageCID, false) {
		t.Fatal("logo offer rejected")
	}
	select {
	case path := <-paths:
		if path != "/logo/"+testImageCID {
			t.Fatalf("path=%q", path)
		}
	case <-time.After(time.Second):
		t.Fatal("sidecar request did not arrive")
	}
}

func TestControlHooksOfferImage(t *testing.T) {
	platform := NewEarlyRoots(&earlyTestTransport{fakeTransport: newFakeTransport(), warmStarted: make(chan WarmRequest, 4)}, "platform")
	hooks := controlHooks(platform, nil)
	cand := Candidate{Chain: "solana", ImageRef: "ipfs://" + testImageCID}
	if !hooks.OfferImage(cand) {
		t.Fatal("image hook rejected")
	}
}
