package engine

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

func TestGatewayDoesNotWaitForKuboWrite(t *testing.T) {
	for _, origin := range []string{"warm", "early", "demand"} {
		t.Run(origin, func(t *testing.T) {
			b := dag.NewRawNode([]byte("verified"))
			c := b.Cid()
			p := &flights{active: make(map[cid.Cid]*flight)}
			hold := make(chan struct{})
			defer func() {
				select {
				case <-hold:
				default:
					close(hold)
				}
			}()
			f, _ := p.launch(c, origin, false, func(f *flight) {
				f.pipeline(context.Background(), c, func(push func(blocks.Block) error) ([]blocks.Block, string, error) {
					return []blocks.Block{b}, "peer", push(b)
				}, func(ctx context.Context, block blocks.Block) error {
					<-hold
					if origin == "warm" {
						return errors.New("rejected")
					}
					return nil
				})
			})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
			defer srv.Close()
			g, e := newGateway(srv.URL, func(c cid.Cid, join bool) (*flight, string) { return p.start(c, true, join, nil) })
			if e != nil {
				t.Fatal(e)
			}
			for i := 0; i < 2; i++ {
				w := httptest.NewRecorder()
				g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+c.String(), nil))
				if w.Code != 200 || w.Body.String() != "verified" || w.Header().Get("X-Accelerator-Winner") != "bitswap" {
					t.Fatal(w.Code, w.Body.String())
				}
			}
			select {
			case <-f.done:
				t.Fatal("reported persisted too early")
			default:
			}
			close(hold)
			select {
			case <-f.done:
			case <-time.After(time.Second):
				t.Fatal("drain timeout")
			}
			if f.err != nil || (f.writeErr != nil) != (origin == "warm") || (f.bytes.Load() == 0) != (origin == "warm") {
				t.Fatal(f.err, f.writeErr, f.bytes.Load())
			}
		})
	}
}

func TestIncompleteFlightNeverServed(t *testing.T) {
	b := dag.NewRawNode([]byte("partial"))
	f := &flight{ready: make(chan struct{}), started: time.Now()}
	f.pipeline(context.Background(), b.Cid(), func(push func(blocks.Block) error) ([]blocks.Block, string, error) {
		return []blocks.Block{b}, "", errors.New("invalid DAG")
	}, nil)
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	g, e := newGateway(srv.URL, func(cid.Cid, bool) (*flight, string) { return f, "join_warm" })
	if e != nil {
		t.Fatal(e)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/ipfs/"+b.Cid().String(), nil))
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
}

func TestPipelineLatePublishAfterCloseReturnsError(t *testing.T) {
	b := dag.NewRawNode([]byte("winner"))
	f := &flight{ready: make(chan struct{}), started: time.Now()}
	var late func(blocks.Block) error
	f.pipeline(context.Background(), b.Cid(), func(push func(blocks.Block) error) ([]blocks.Block, string, error) {
		late = push
		return []blocks.Block{b}, "peer", push(b)
	}, func(context.Context, blocks.Block) error { return nil })
	if late == nil {
		t.Fatal("publisher not captured")
	}
	if err := late(dag.NewRawNode([]byte("late"))); !errors.Is(err, errWritebackClosed) {
		t.Fatal(err)
	}
}

func TestPipelineWritesBlocksConcurrently(t *testing.T) {
	leafs := make([]blocks.Block, 4)
	for i := range leafs {
		leafs[i] = dag.NewRawNode([]byte{byte(i), byte(i + 1)})
	}
	f := &flight{ready: make(chan struct{}), started: time.Now()}
	entered := make(chan struct{}, len(leafs))
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.pipeline(context.Background(), leafs[0].Cid(), func(push func(blocks.Block) error) ([]blocks.Block, string, error) {
			for _, b := range leafs {
				if err := push(b); err != nil {
					return nil, "", err
				}
			}
			return leafs, "peer", nil
		}, func(ctx context.Context, block blocks.Block) error {
			entered <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	for i := 0; i < len(leafs); i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatalf("only %d writes entered", i)
		}
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("drain timeout")
	}
	if f.writeErr != nil || f.bytes.Load() == 0 {
		t.Fatal(f.writeErr, f.bytes.Load())
	}
}
