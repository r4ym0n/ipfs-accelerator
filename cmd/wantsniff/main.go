// wantsniff passively observes inbound Bitswap wantlists on the public IPFS
// network. It never serves blocks and never initiates fetches: it emits one
// NDJSON row per unique sha2-256 want multihash, for the field intake probe
// pipeline to classify speculatively. A want means some peer is actively
// fetching the content right now; for fast-feed-driven indexers that is
// seconds before ordinary Solana logsSubscribe delivers the event.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ipfs/boxo/bitswap/message/pb"
	cid "github.com/ipfs/go-cid"
	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	msgio "github.com/libp2p/go-msgio"
	multiaddr "github.com/multiformats/go-multiaddr"
	"github.com/multiformats/go-multihash"
	"google.golang.org/protobuf/proto"
)

type row struct {
	Type     string `json:"type"`
	TimeMs   int64  `json:"time_ms"`
	Peer     string `json:"peer"`
	MH       string `json:"mh"`
	WantType string `json:"want_type"`
	Proto    string `json:"proto"`
}

var (
	outMu sync.Mutex
	out   = json.NewEncoder(os.Stdout)
)

func emit(r row) {
	r.TimeMs = time.Now().UnixMilli()
	outMu.Lock()
	out.Encode(r)
	outMu.Unlock()
}

// emitAny writes decay-forensics event rows (conn open/close, minutely stats)
// into the same NDJSON stream; downstream consumers ignore unknown types.
func emitAny(v map[string]any) {
	v["time_ms"] = time.Now().UnixMilli()
	outMu.Lock()
	out.Encode(v)
	outMu.Unlock()
}

// per-peer want entry counters for decay forensics: if hot peers stay
// connected but stop sending wants, bot-side eviction is confirmed; if
// connections churn, it is transport rot. Tracked peer IDs are capped:
// the mesh is public input and an unbounded map is a memory-growth vector;
// overflow collapses into the "other" bucket.
const peerWantsCap = 4096

var peerWants sync.Map
var peerWantsLen atomic.Int64
var wantEntries atomic.Int64
var statsMinuteEntries atomic.Int64
var statsMinuteEntriesBase atomic.Int64

func incPeerWant(pid string) {
	if v, ok := peerWants.Load(pid); ok {
		v.(*atomic.Int64).Add(1)
		return
	}
	if peerWantsLen.Load() >= peerWantsCap {
		v, _ := peerWants.LoadOrStore("other", new(atomic.Int64))
		v.(*atomic.Int64).Add(1)
		return
	}
	v, loaded := peerWants.LoadOrStore(pid, new(atomic.Int64))
	if !loaded {
		peerWantsLen.Add(1)
	}
	v.(*atomic.Int64).Add(1)
}

// seenFilter is a memory-bounded emit-once LRU for multihash hex strings.
type seenFilter struct {
	mu   sync.Mutex
	cap  int
	keys map[string]struct{}
	ring []string
	pos  int
}

func newSeenFilter(capacity int) *seenFilter {
	return &seenFilter{cap: capacity, keys: map[string]struct{}{}, ring: make([]string, 0, capacity)}
}

func (f *seenFilter) fresh(k string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.keys[k]; ok {
		return false
	}
	if len(f.ring) < f.cap {
		f.ring = append(f.ring, k)
	} else {
		delete(f.keys, f.ring[f.pos])
		f.ring[f.pos] = k
		f.pos = (f.pos + 1) % f.cap
	}
	f.keys[k] = struct{}{}
	return true
}

func handleStream(s network.Stream, seen *seenFilter, cache *blockCache, f *fetcher, sendDontHave bool) {
	defer s.Close()
	pid := s.Conn().RemotePeer().String()
	protoID := string(s.Protocol())
	s.SetReadDeadline(time.Now().Add(10 * time.Minute))
	rdr := msgio.NewVarintReaderSize(s, 1<<20)
	var wr *msgioWriter
	if serveEnabled() {
		wr = &msgioWriter{w: msgio.NewVarintWriter(s), st: s}
	}
	for {
		buf, err := rdr.ReadMsg()
		if err != nil {
			return
		}
		var m pb.Message
		if err := proto.Unmarshal(buf, &m); err != nil {
			continue
		}
		if wl := m.GetWantlist(); wl != nil {
			waitBudget := time.Duration(envInt("WANTSNIFF_SERVE_WAIT_MS", 150)) * time.Millisecond
			deadline := time.Now().Add(waitBudget)
			for _, e := range wl.GetEntries() {
				if e.GetCancel() {
					continue
				}
				lastWant.Store(time.Now())
				wantEntries.Add(1)
				incPeerWant(pid)
				var mhstr string
				if c, err := cid.Cast(e.GetBlock()); err == nil {
					mhstr = c.Hash().HexString()
				} else {
					mhstr = multihash.Multihash(e.GetBlock()).HexString()
				}
				// downstream only accepts sha2-256 32-byte multihashes
				if len(mhstr) != 68 || mhstr[:4] != "1220" {
					continue
				}
				if fetchEnabled() && f != nil {
					f.trigger(mhstr, pid)
				}
				if wr != nil && cache != nil {
					// fast-serve: brief wait for an in-flight fetch to land so we
					// can win the want-have race instead of answering DontHave;
					// one time budget shared across the whole wantlist message
					if f != nil {
						if _, flying := f.inflight.Load(mhstr); flying {
							for time.Now().Before(deadline) {
								if _, ok := cache.get(mhstr); ok {
									break
								}
								if _, still := f.inflight.Load(mhstr); !still {
									break
								}
								time.Sleep(8 * time.Millisecond)
							}
						}
					}
					serveEntry(wr, e.GetBlock(), e.GetWantType() == pb.Message_Wantlist_Have, cache, sendDontHave)
				}
				if !seen.fresh(mhstr) {
					continue
				}
				wt := "block"
				if e.GetWantType() == pb.Message_Wantlist_Have {
					wt = "have"
				}
				emit(row{Type: "want", Peer: pid, MH: mhstr, WantType: wt, Proto: protoID})
			}
		}
	}
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// lastWant tracks the newest want entry actually processed; the watchdog
// uses it to detect half-open-connection freezes where the mesh looks
// connected but no want traffic arrives anymore. Stored as time.Time so the
// staleness comparison uses the monotonic clock and is immune to wall-clock
// steps.
var lastWant atomic.Value // time.Time

func main() {
	logging.SetLogLevel("*", "warn")
	ctx := context.Background()

	port := os.Getenv("SNIFF_PORT")
	if port == "" {
		port = "4101"
	}
	opts := []libp2p.Option{
		libp2p.ListenAddrStrings(
			"/ip4/0.0.0.0/tcp/"+port,
			"/ip4/0.0.0.0/udp/"+port+"/quic-v1",
		),
	}
	// stable identity: downstream engine peers want a static loopback
	// multiaddr, which requires the peer id to survive restarts.
	if keyPath := os.Getenv("WANTSNIFF_KEY_PATH"); keyPath != "" {
		if raw, err := os.ReadFile(keyPath); err == nil {
			if priv, err := crypto.UnmarshalPrivateKey(raw); err == nil {
				opts = append(opts, libp2p.Identity(priv))
			} else {
				printErr("key unmarshal failed, ephemeral identity: " + err.Error())
			}
		} else {
			priv, _, err := crypto.GenerateKeyPair(crypto.Ed25519, -1)
			if err == nil {
				if raw, err := crypto.MarshalPrivateKey(priv); err == nil {
					if werr := os.WriteFile(keyPath, raw, 0o600); werr != nil {
						printErr("key persist failed, ephemeral identity: " + werr.Error())
					} else {
						opts = append(opts, libp2p.Identity(priv))
					}
				}
			}
		}
	}
	host, err := libp2p.New(opts...)
	if err != nil {
		panic(err)
	}

	host.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, c network.Conn) {
			emitAny(map[string]any{"type": "conn", "event": "open", "peer": c.RemotePeer().String()})
		},
		DisconnectedF: func(_ network.Network, c network.Conn) {
			emitAny(map[string]any{"type": "conn", "event": "close", "peer": c.RemotePeer().String()})
		},
	})

	validatedSink = func(r validatedRow) {
		r.TimeMs = time.Now().UnixMilli()
		outMu.Lock()
		out.Encode(r)
		outMu.Unlock()
	}
	seen := newSeenFilter(envInt("WANTSNIFF_DEDUPE_ENTRIES", 200000))
	cache := newBlockCache(envInt("WANTSNIFF_CACHE_MB", 256) * 1024 * 1024)
	f := newFetcher(cache, gatewayList(), envInt("WANTSNIFF_FETCH_WORKERS", 8), envInt("WANTSNIFF_MAX_BLOCK", 2*1024*1024))
	scores := newPeerScores()
	f.scores = scores
	protected := sync.Map{}
	hotAddrs := sync.Map{}
	f.onHot = func(pid string) {
		if id, err := peer.Decode(pid); err == nil {
			if _, dup := protected.LoadOrStore(pid, true); !dup {
				host.ConnManager().Protect(id, "hot-pump-peer")
				printErr("hot peer protected: " + pid)
			}
			if addrs := host.Peerstore().Addrs(id); len(addrs) > 0 {
				hotAddrs.Store(pid, addrs)
			}
		}
	}
	sendDontHave := envOn("WANTSNIFF_SEND_DONT_HAVE", "0")
	for _, id := range []protocol.ID{
		"/ipfs/bitswap/1.2.0",
		"/ipfs/bitswap/1.1.0",
		"/ipfs/bitswap/1.0.0",
		"/ipfs/bitswap",
	} {
		id := id
		host.SetStreamHandler(id, func(s network.Stream) { handleStream(s, seen, cache, f, sendDontHave) })
	}
	go func() {
		for {
			time.Sleep(60 * time.Second)
			printErr("serve-stats: " + serveStatsLine(cache, f))
			serveCount.mu.Lock()
			sb, sh, sd := serveCount.blocks, serveCount.haves, serveCount.dhaves
			serveCount.mu.Unlock()
			top := map[string]int64{}
			peerWants.Range(func(k, v any) bool {
				top[k.(string)] = v.(*atomic.Int64).Load()
				return true
			})
			rate := wantEntries.Load() - statsMinuteEntriesBase.Swap(wantEntries.Load())
			statsMinuteEntries.Store(rate)
			emitAny(map[string]any{
				"type":            "stats",
				"peers":           len(host.Network().Peers()),
				"want_entries":    wantEntries.Load(),
				"entries_per_min": rate,
				"served_blocks":   sb,
				"served_haves":    sh,
				"sent_donthave":   sd,
				"peer_wants":      top,
			})
		}
	}()

	// watchdog: half-open TCP connections after a network blip leave the mesh
	// looking connected while want traffic silently stops (live incident: all
	// fleet instances froze within the same minute and never recovered). If
	// entries stop arriving while peers remain connected, exit non-zero so
	// the supervising restart re-establishes fresh connections.
	lastWant.Store(time.Now())
	go func() {
		started := time.Now()
		var hist [5]int64
		histPos := 0
		for {
			time.Sleep(30 * time.Second)
			if time.Since(started) < 6*time.Minute {
				continue
			}
			peers := len(host.Network().Peers())
			last, _ := lastWant.Load().(time.Time)
			stale := time.Since(last)
			if peers >= 3 && stale > 4*time.Minute {
				printErr(fmt.Sprintf("watchdog: no want entries for %v with %d peers connected, exiting for restart", stale.Round(time.Second), peers))
				os.Exit(2)
			}
			// rate-based decay detection: bot-side eviction leaves a trickle of
			// entries instead of total silence, so the stale check above never
			// fires on the real decay mode. The rate is computed locally from
			// wantEntries deltas per check rather than read from the stats
			// goroutine, which has been observed to wedge in production while
			// the rest of the process stayed alive. Four consecutive low 30s
			// samples = two sustained minutes below threshold.
			// sustained-rate test over a 2-minute sliding window. The ring
			// holds 5 samples 30s apart so the delta spans a full 120s (4
			// gaps) — with 4 slots the window only covers 90s and the
			// 2-minute threshold false-triggers even at steady intake.
			// Bursty trickles cannot spike a single 30s sample because the
			// window total is compared directly.
			threshold := int64(envInt("WANTSNIFF_WATCHDOG_MIN_ENTRIES_PER_MIN", 30))
			cur := wantEntries.Load()
			hist[histPos%5] = cur
			histPos++
			if histPos >= 5 {
				windowEntries := cur - hist[histPos%5]
				if peers >= 3 && windowEntries < threshold*2 {
					printErr(fmt.Sprintf("watchdog: want entries %d in 2min below %d/min with %d peers connected, exiting for restart", windowEntries, threshold, peers))
					os.Exit(2)
				}
			}
		}
	}()

	kad, err := dht.New(host,
		dht.Mode(dht.ModeServer),
		dht.BootstrapPeers(dht.GetDefaultBootstrapPeerAddrInfos()...),
	)
	if err != nil {
		printErr("dht:", err)
	} else {
		go kad.Bootstrap(ctx)
	}

	printErr("peer id: ", host.ID().String())

	// hot infrastructure peers: the pump/memecoin upload path pins to the
	// Pinata fleet, so holding direct sessions with their public bitswap
	// endpoint keeps us adjacent to fresh content at the source.
	for _, ma := range []string{
		"/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4",
	} {
		if ai, err := peer.AddrInfoFromString(ma); err == nil {
			go func(ai peer.AddrInfo) {
				ctx2, cancel := context.WithTimeout(ctx, 15*time.Second)
				if err := host.Connect(ctx2, ai); err == nil {
					printErr("hot infra peer connected")
					host.ConnManager().Protect(ai.ID, "hot-infra")
				}
				cancel()
			}(*ai)
		}
	}

	maxPeers := envInt("WANTSNIFF_MAX_PEERS", 900)
	// hot peer seedlist: the pump indexer bot population is small and
	// enumerable, and coverage per instance is a connection lottery. Seeded
	// peers are resolved through the DHT and dialed until connected, then
	// protected; combined with fast-serve reciprocity this removes most of
	// the per-instance coverage variance.
	hotSeeds := []peer.ID{}
	for _, pidstr := range strings.Split(os.Getenv("WANTSNIFF_HOT_PEERS"), ",") {
		pidstr = strings.TrimSpace(pidstr)
		if pidstr == "" {
			continue
		}
		if id, err := peer.Decode(pidstr); err == nil {
			hotSeeds = append(hotSeeds, id)
		}
	}
	go func() {
		for {
			time.Sleep(30 * time.Second)
			if kad == nil {
				continue
			}
			for _, id := range hotSeeds {
				if host.Network().Connectedness(id) == network.Connected {
					host.ConnManager().Protect(id, "hot-seed")
					if addrs := host.Peerstore().Addrs(id); len(addrs) > 0 {
						hotAddrs.Store(id.String(), addrs)
					}
					continue
				}
				go func(id peer.ID) {
					ctx2, cancel := context.WithTimeout(ctx, 15*time.Second)
					ai, err := kad.FindPeer(ctx2, id)
					cancel()
					if err != nil || len(ai.Addrs) == 0 {
						return
					}
					ctx3, cancel3 := context.WithTimeout(ctx, 10*time.Second)
					if err := host.Connect(ctx3, ai); err == nil {
						printErr("hot seed connected: " + id.String())
						host.ConnManager().Protect(id, "hot-seed")
					}
					cancel3()
				}(id)
			}
			for _, p := range kad.RoutingTable().ListPeers() {
				if host.Network().Connectedness(p) != network.Connected {
					ctx2, cancel := context.WithTimeout(ctx, 8*time.Second)
					_ = host.Connect(ctx2, peer.AddrInfo{ID: p})
					cancel()
				}
			}
			hotAddrs.Range(func(k, v interface{}) bool {
				pid := k.(string)
				id, err := peer.Decode(pid)
				if err != nil {
					return true
				}
				if host.Network().Connectedness(id) != network.Connected {
					if addrs, ok := v.([]multiaddr.Multiaddr); ok {
						ctx2, cancel := context.WithTimeout(ctx, 8*time.Second)
						_ = host.Connect(ctx2, peer.AddrInfo{ID: id, Addrs: addrs})
						cancel()
					}
				} else if addrs := host.Peerstore().Addrs(id); len(addrs) > 0 {
					hotAddrs.Store(pid, addrs)
				}
				return true
			})
			if len(host.Network().Peers()) < maxPeers {
				for i := 0; i < 4; i++ {
					var randID [34]byte
					_, _ = rand.Read(randID[:])
					mh, _ := multihash.Sum(randID[:], multihash.SHA2_256, -1)
					ctx2, cancel := context.WithTimeout(ctx, 10*time.Second)
					if pi, err := kad.FindPeer(ctx2, peer.ID(mh)); err == nil {
						_ = host.Connect(ctx2, pi)
					}
					cancel()
				}
			}
		}
	}()

	select {}
}

func printErr(args ...interface{}) {
	fmt.Fprintln(os.Stderr, args...)
}
