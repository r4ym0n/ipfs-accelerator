package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/log"
	"ipfs-accelerator/internal/chainfeed"
	"ipfs-accelerator/internal/chainfeed/bsc"
	"ipfs-accelerator/internal/chainfeed/platforms"
)

const eventBuffer = 128

type jsonWriter struct {
	mu sync.Mutex
	f  *os.File
}

func openJSONL(path string) (*jsonWriter, error) {
	w := &jsonWriter{f: os.Stdout}
	if path == "" {
		return w, nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &jsonWriter{f: f}, nil
}

func (w *jsonWriter) write(row interface{}) {
	data, err := json.Marshal(row)
	if err != nil {
		return
	}
	w.mu.Lock()
	_, _ = w.f.Write(append(data, '\n'))
	w.mu.Unlock()
}

func (w *jsonWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f != os.Stdout {
		_ = w.f.Close()
	}
}

type eventRow struct {
	Type string `json:"type"`
	chainfeed.Signal
}

type subscriber struct {
	ch   chan eventRow
	once sync.Once
}

type broker struct {
	mu      sync.RWMutex
	subs    map[*subscriber]bool
	dropped atomic.Uint64
}

func newBroker() *broker { return &broker{subs: make(map[*subscriber]bool)} }

func (b *broker) publish(row eventRow) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for sub := range b.subs {
		select {
		case sub.ch <- row:
		default:
			b.dropped.Add(1)
		}
	}
}

func (b *broker) add() *subscriber {
	sub := &subscriber{ch: make(chan eventRow, eventBuffer)}
	b.mu.Lock()
	b.subs[sub] = true
	b.mu.Unlock()
	return sub
}

func (b *broker) remove(sub *subscriber) {
	sub.once.Do(func() {
		b.mu.Lock()
		delete(b.subs, sub)
		b.mu.Unlock()
		close(sub.ch)
	})
}

func (b *broker) count() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subs)
}

func parseSelectors(spec string) map[string]bool {
	out := make(map[string]bool)
	if strings.TrimSpace(spec) == "" {
		return platforms.DefaultFlapSelectors()
	}
	for _, item := range strings.Split(spec, ",") {
		item = strings.ToLower(strings.TrimSpace(item))
		if item != "" {
			out[item] = true
		}
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func loopbackOnly(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" || strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func serveHTTP(addr string, status func() interface{}, br *broker) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(status())
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		sub := br.add()
		defer br.remove(sub)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"type": "hello", "ts": time.Now().UnixMilli()})
		flusher.Flush()
		heartbeat := time.NewTicker(10 * time.Second)
		defer heartbeat.Stop()
		for {
			select {
			case row, ok := <-sub.ch:
				if !ok {
					return
				}
				if err := json.NewEncoder(w).Encode(row); err != nil {
					return
				}
				flusher.Flush()
			case <-heartbeat.C:
				if err := json.NewEncoder(w).Encode(map[string]interface{}{"type": "heartbeat", "ts": time.Now().UnixMilli()}); err != nil {
					return
				}
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("blockfeed HTTP server failed", "err", err)
		}
	}()
	return srv
}

func main() {
	networkName := flag.String("network", "mainnet", "BSC network: mainnet or chapel")
	targetSpec := flag.String("target", "", "comma separated gateway/upstream enodes, or @file")
	listen := flag.String("listen", "127.0.0.1:0", "devp2p listen address")
	nodeKey := flag.String("nodekey", "", "optional devp2p node key path")
	platformSpec := flag.String("platforms", "", "comma separated platform decoders: flap,fourmeme,grafun; empty enables all")
	selectorSpec := flag.String("selectors", "", "comma separated Flap calldata selector whitelist")
	jsonlPath := flag.String("jsonl", "", "optional NDJSON output path; empty writes to stdout")
	httpAddr := flag.String("http", "127.0.0.1:6061", "loopback status/event HTTP listen address")
	summaryEvery := flag.Duration("summary-interval", 10*time.Second, "summary log interval")
	duration := flag.Duration("duration", 0, "optional measurement duration")
	verify := flag.Bool("verify", true, "validate Parlia header/body before emitting blocks")
	noDiscovery := flag.Bool("nodiscover", true, "disable random discovery and use only static targets")
	maxPeers := flag.Int("maxpeers", 8, "maximum devp2p peers")
	verbosity := flag.Int("verbosity", 3, "geth log verbosity 0-5")
	flag.Parse()

	log.SetDefault(log.NewLogger(log.NewTerminalHandlerWithLevel(os.Stderr, log.FromLegacyLevel(*verbosity), false)))
	if strings.TrimSpace(*targetSpec) == "" {
		fmt.Fprintln(os.Stderr, "specify --target with the bsc-gateway enode")
		os.Exit(2)
	}
	if !loopbackOnly(*httpAddr) {
		fmt.Fprintln(os.Stderr, "--http must bind a loopback address")
		os.Exit(2)
	}
	network, err := bsc.LookupNetwork(*networkName)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	targets, err := bsc.ParseNodes(*targetSpec)
	if err != nil || len(targets) == 0 {
		fmt.Fprintf(os.Stderr, "invalid target: %v\n", err)
		os.Exit(2)
	}
	key, err := bsc.LoadNodeKey(*nodeKey)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	selectors := parseSelectors(*selectorSpec)
	decoders, err := platforms.Enabled(*platformSpec, selectors)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	out, err := openJSONL(*jsonlPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer out.close()
	br := newBroker()
	scanner := chainfeed.NewScanner(decoders)

	var streamOnce sync.Once
	client, err := bsc.NewClient(network, *verify, func(ev bsc.BlockEvent) {
		streamOnce.Do(func() {
			log.Info("NewBlock stream ready", "number", ev.Number, "hash", ev.Hash.TerminalString(),
				"peer", ev.Peer.TerminalString(), "txs", len(ev.Block.Transactions()), "block_delay_ms", int64(ev.ReceivedAt.Sub(ev.BlockTime)/time.Millisecond))
		})
		for _, signal := range scanner.ScanBlock(chainfeed.BlockInput{
			Number: ev.Number, Hash: ev.Hash, Peer: ev.Peer.String(), First: ev.First,
			ReceivedAt: ev.ReceivedAt, BlockTime: ev.BlockTime, Transactions: ev.Block.Transactions(),
		}) {
			row := eventRow{Type: "signal", Signal: signal}
			out.write(row)
			br.publish(row)
			log.Info("NewBlock signal", "platform", signal.Platform, "kind", signal.Kind, "cid", signal.CID,
				"request_id", signal.RequestID, "tx", signal.TxHash, "selector", signal.Selector,
				"extractor", signal.Extractor, "block", signal.BlockNumber, "block_delay_ms", int64(signal.BlockDelayMS))
		}
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	srv, err := bsc.Start(client, bsc.Options{
		Name: "bsc-blockfeed/v0.1.0", Key: key, ListenAddr: *listen, NAT: "none",
		MaxPeers: *maxPeers, NoDiscovery: *noDiscovery, Static: targets, Trusted: targets,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	started := time.Now()
	status := func() interface{} {
		return map[string]interface{}{
			"network": *networkName, "peer_count": client.PeerCount(), "started_ms": started.UnixMilli(),
			"uptime_ms": time.Since(started).Milliseconds(), "verify": *verify,
			"platforms": platforms.Names(decoders), "selectors": sortedKeys(selectors),
			"transport": client.StatsSnapshot(), "scanner": scanner.Stats(),
			"event_subscribers": br.count(), "dropped_events": br.dropped.Load(),
		}
	}
	httpSrv := serveHTTP(*httpAddr, status, br)
	log.Info("bsc-blockfeed started", "network", *networkName, "targets", len(targets), "self", srv.Self().URLv4(),
		"platforms", platforms.Names(decoders), "selectors", sortedKeys(selectors), "verify", *verify, "http", *httpAddr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var deadline <-chan time.Time
	if *duration > 0 {
		deadline = time.After(*duration)
	}
	ticker := time.NewTicker(*summaryEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			stats := scanner.Stats()
			log.Info("bsc-blockfeed summary", "peers", client.PeerCount(), "blocks", stats.Blocks,
				"first_blocks", stats.FirstBlocks, "txs", stats.Transactions, "signals", stats.Signals,
				"platform_hits", stats.PlatformHits, "filtered", stats.Filtered, "duplicate_tx", stats.DuplicateTx,
				"subscribers", br.count(), "dropped_events", br.dropped.Load())
		case <-deadline:
			_ = httpSrv.Close()
			srv.Stop()
			return
		case <-ctx.Done():
			_ = httpSrv.Close()
			srv.Stop()
			return
		}
	}
}
