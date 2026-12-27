// upstreamhint is the reference upload-side hint producer for the intake
// upload-hint path. An upload pipeline (or a thin proxy in front of it)
// POSTs the bytes it is about to pin; this service precomputes the final
// IPFS CID with the standard UnixFS importer layouts verified exact in
// R279 and streams hint signals over loopback NDJSON, where
// INTAKE_UPLOAD_HINT_ENDPOINT consumes them as trust=hint speculative
// prewarm — minutes before the metadata URI ever reaches the chain.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	chunker "github.com/ipfs/boxo/chunker"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	dagutils "github.com/ipfs/boxo/ipld/merkledag/dagutils"
	balanced "github.com/ipfs/boxo/ipld/unixfs/importer/balanced"
	imphelp "github.com/ipfs/boxo/ipld/unixfs/importer/helpers"
	"github.com/ipfs/go-cid"
)

// importCID reproduces research/rounds/r279/hash_unixfs.go: the balanced
// UnixFS importer over the default chunker, exact-verified against 200/200
// real pump image CIDs.
func importCID(body []byte, version int, rawLeaves bool) (cid.Cid, error) {
	prefix, err := dag.PrefixForCidVersion(version)
	if err != nil {
		return cid.Undef, err
	}
	ds := dagutils.NewMemoryDagService()
	params := imphelp.DagBuilderParams{
		Dagserv:    ds,
		Maxlinks:   imphelp.DefaultLinksPerBlock,
		RawLeaves:  rawLeaves,
		CidBuilder: prefix,
	}
	builder, err := params.New(chunker.NewSizeSplitter(bytes.NewReader(body), chunker.DefaultBlockSize))
	if err != nil {
		return cid.Undef, err
	}
	root, err := balanced.Layout(builder)
	if err != nil {
		return cid.Undef, err
	}
	return root.Cid(), nil
}

type layout struct {
	version   int
	rawLeaves bool
}

var layouts = map[string]layout{
	// pinata v3 style dominates current pump uploads (R279)
	"v1-raw": {1, true},
	"v0-pb":  {0, false},
	"v1-pb":  {1, false},
}

type broker struct {
	mu   sync.Mutex
	subs map[chan []byte]struct{}
	rows [][]byte // small ring for late subscribers; startup burst only
}

func newBroker() *broker {
	return &broker{subs: map[chan []byte]struct{}{}}
}

func (b *broker) publish(row []byte) {
	b.mu.Lock()
	// ring of the most recent rows: replay-on-reconnect exists so a consumer
	// that reconnects catches hints posted while it was down — keeping the
	// first rows forever would do the opposite once full.
	b.rows = append(b.rows, row)
	if len(b.rows) > 1024 {
		b.rows = b.rows[len(b.rows)-1024:]
	}
	for ch := range b.subs {
		select {
		case ch <- row:
		default:
		}
	}
	b.mu.Unlock()
}

func (b *broker) subscribe() (chan []byte, [][]byte, func()) {
	ch := make(chan []byte, 256)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	backlog := append([][]byte(nil), b.rows...)
	b.mu.Unlock()
	return ch, backlog, func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
	}
}

func main() {
	listen := flag.String("listen", "127.0.0.1:16062", "loopback listen address")
	defaultLayout := flag.String("layout", "v1-raw", "default unixfs layout when the request omits it")
	maxBytes := flag.Int64("max-bytes", 32<<20, "max POST body size")
	flag.Parse()

	br := newBroker()
	mux := newMux(br, *defaultLayout, *maxBytes)

	log.Printf("upstreamhint listening on %s", *listen)
	log.Fatal(http.ListenAndServe(*listen, mux))
}

func newMux(br *broker, defaultLayout string, maxBytes int64) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		fl, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", 500)
			return
		}
		ch, backlog, unsub := br.subscribe()
		defer unsub()
		for _, row := range backlog {
			w.Write(row)
		}
		fl.Flush()
		// heartbeat keeps the consumer's read timeout alive (SignalStreamSource
		// treats a read timeout as a stalled stream)
		beat := time.NewTicker(10 * time.Second)
		defer beat.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case row := <-ch:
				w.Write(row)
				fl.Flush()
			case <-beat.C:
				fmt.Fprint(w, "{\"type\":\"heartbeat\"}\n")
				fl.Flush()
			}
		}
	})

	mux.HandleFunc("/v1/hint", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", 405)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBytes))
		if err != nil || len(body) == 0 {
			http.Error(w, "bad body", 400)
			return
		}
		q := r.URL.Query()
		layoutName := q.Get("layout")
		if layoutName == "" {
			layoutName = defaultLayout
		}
		lay, ok := layouts[layoutName]
		if !ok {
			http.Error(w, "unknown layout", 400)
			return
		}
		c, err := importCID(body, lay.version, lay.rawLeaves)
		if err != nil {
			http.Error(w, "import: "+err.Error(), 500)
			return
		}
		kind := q.Get("kind")
		if kind != "metadata" {
			kind = "image"
		}
		cidStr := c.String()
		key := q.Get("key")
		if key == "" {
			key = cidStr
		}
		// the consumer caps keys at 256 characters (not bytes)
		if len([]rune(key)) > 256 {
			http.Error(w, "key too long", 400)
			return
		}
		for _, ref := range []string{q.Get("image_ref"), q.Get("metadata_ref")} {
			if len(ref) > 1024 {
				http.Error(w, "ref too long", 400)
				return
			}
		}
		row := map[string]any{
			"type":   "signal",
			"kind":   kind,
			"trust":  "hint",
			"cid":    cidStr,
			"key":    key,
			"chain":  "solana",
			"source": "upload-hint",
		}
		if ref := q.Get("image_ref"); ref != "" && kind == "image" {
			row["image_ref"] = ref
		} else if kind == "image" {
			row["image_ref"] = "ipfs://" + cidStr
		}
		if ref := q.Get("metadata_ref"); ref != "" && kind == "metadata" {
			row["metadata_ref"] = ref
		} else if kind == "metadata" {
			row["metadata_ref"] = "ipfs://" + cidStr
		}
		if seen := q.Get("seen_ms"); seen != "" {
			var v int64
			if _, err := fmt.Sscan(seen, &v); err == nil {
				row["seen_ms"] = v
			}
		}
		data, err := json.Marshal(row)
		if err != nil {
			http.Error(w, "marshal", 500)
			return
		}
		// the consumer reads lines with a 64KiB cap; a larger row would kill
		// its stream on every reconnect, so oversized rows must never publish.
		if len(data) >= 65536 {
			http.Error(w, "row too large", 400)
			return
		}
		br.publish(append(data, '\n'))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"cid": cidStr, "kind": kind, "layout": layoutName, "bytes": len(body)})
	})

	return mux
}
