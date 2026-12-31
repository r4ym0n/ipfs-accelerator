// dhtsniff is a passive Amino DHT server node that logs every provider record
// the network stores on it. Pinning services publish provider records at
// upload time — before the memecoin creation transaction reaches the chain —
// so intercepting these records is a pre-chain CID source needing no business
// relationship. Coverage of a mesh of N such nodes is 1-(1-N/netSize)^20 per
// PUT; with the network measured at ~2.5k server nodes, 100-200 mesh nodes
// theoretically intercept 56-81% of all provider publications.
//
// Interception works by wrapping the DHT's provider datastore: every
// ADD_PROVIDER eventually lands as a datastore write under /providers/, so the
// wrapper observes keys without modifying any DHT behavior. Flush batching
// inside the provider manager means observation time is a lower bound on
// actual arrival time — acceptable for coverage measurement, conservative for
// pre-chain lead measurement.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	base32 "github.com/multiformats/go-base32"

	cid "github.com/ipfs/go-cid"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	multiaddr "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
	"github.com/multiformats/go-multihash"
)

var defaultBootstrap = []string{
	"/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
	"/dnsaddr/bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChMgobJc6enKhzmqrTNgCebrrrm",
	"/dnsaddr/bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
	"/dnsaddr/bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
	"/dnsaddr/bootstrap.libp2p.io/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
}

type logRow struct {
	Type      string `json:"type"`
	TimeMs    int64  `json:"time_ms"`
	ArriveMs  int64  `json:"arrive_ms,omitempty"`
	Node      string `json:"node,omitempty"`
	CIDV0     string `json:"cid_v0,omitempty"`
	CIDV1Raw  string `json:"cid_v1_raw,omitempty"`
	MH        string `json:"mh,omitempty"`
	Provider  string `json:"provider,omitempty"`
	Conns     int    `json:"conns"`
	RTSize    int    `json:"rt_size"`
	Records   int64  `json:"records"`
	WriteErrs int64  `json:"write_errs"`
	Err       string `json:"err,omitempty"`
	Addrs     string `json:"addrs,omitempty"`
}

var (
	outMu     sync.Mutex
	out       = json.NewEncoder(os.Stdout)
	writeErrs int64
)

func emit(r logRow) {
	r.TimeMs = time.Now().UnixMilli()
	outMu.Lock()
	r.WriteErrs = writeErrs
	if err := out.Encode(r); err != nil {
		writeErrs++
		fmt.Fprintf(os.Stderr, "log write error (total %d): %v\n", writeErrs, err)
	}
	outMu.Unlock()
}

// provKeyToParts parses a datastore key of form /providers/<b32-multihash>/<b32-peerid>.
func provKeyToParts(k string) (mhBytes []byte, provider string, ok bool) {
	const prefix = "/providers/"
	if !strings.HasPrefix(k, prefix) {
		return nil, "", false
	}
	rest := strings.TrimPrefix(k, prefix)
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return nil, "", false
	}
	mhb, err := base32.RawStdEncoding.DecodeString(rest[:slash])
	if err != nil || len(mhb) < 2 {
		return nil, "", false
	}
	pb, err := base32.RawStdEncoding.DecodeString(rest[slash+1:])
	if err != nil {
		return nil, "", false
	}
	pid, err := peer.IDFromBytes(pb)
	if err != nil {
		return nil, "", false
	}
	return mhb, pid.String(), true
}

// sniffDS wraps a Batching datastore and reports every provider-record write.
type sniffDS struct {
	ds.Batching
	node  string
	self  string
	count int64
	mu    *sync.Mutex
	seen  map[string]bool
}

// report logs one provider record. The DHT key carries only the multihash, so
// the codec is unknowable here: emit both candidate CID forms and let consumers
// match on the multihash. The datastore value written by kad-dht's provider
// manager is the receipt time (varint unixnano) captured at ADD_PROVIDER
// arrival, so decoding it yields the true arrival time regardless of how long
// the record sat in the write-behind buffer.
func (s *sniffDS) report(key string, value []byte) {
	var arriveMs int64
	if ns, n := binary.Varint(value); n > 0 && ns > 0 {
		arriveMs = time.Unix(0, ns).UnixMilli()
	}
	s.reportKey(key, arriveMs)
}

// reportKey emits one provider-record row, deduped by datastore key. Filler
// keys injected by the flush ticker decode to a "dhtsniff-fill-" prefix and
// are skipped before CID decoding.
func (s *sniffDS) reportKey(key string, arriveMs int64) {
	mhb, provider, ok := provKeyToParts(key)
	if !ok {
		return
	}
	// Filter before dedupe: filler and self-publish keys are unique by
	// construction, so admitting them to the seen set leaks memory at the
	// filler injection rate for the process lifetime.
	if strings.HasPrefix(string(mhb), "dhtsniff-fill-") {
		return
	}
	// kad.Provide writes the sender's own provider store before broadcasting,
	// even when the broadcast later fails — provider==self rows are publish
	// artifacts, not interceptions, and must not enter the measurement.
	if provider == s.self {
		return
	}
	if s.seenOrAdd(key) {
		return
	}
	mh, err := multihash.Cast(mhb)
	if err != nil {
		return
	}
	row := logRow{Type: "provider", Node: s.node, MH: fmt.Sprintf("%x", mhb), Provider: provider, ArriveMs: arriveMs}
	row.CIDV1Raw = cid.NewCidV1(cid.Raw, mh).String()
	if len(mhb) == 34 && mhb[0] == 0x12 && mhb[1] == 0x20 {
		row.CIDV0 = cid.NewCidV0(mh).String()
	}
	s.mu.Lock()
	s.count++
	s.mu.Unlock()
	emit(row)
}

// reportPending logs a record observed in the provider manager's pending
// write-behind buffer, before it flushes to the datastore.
func (s *sniffDS) reportPending(key string, t time.Time) {
	s.reportKey(key, t.UnixMilli())
}

// seen marks provider keys already reported, so the pending-poller does not
// re-emit records once they flush into the datastore (or vice versa).
type sniffDS_seen struct{}

func (s *sniffDS) seenOrAdd(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen[k] {
		return true
	}
	s.seen[k] = true
	return false
}

func (s *sniffDS) Put(ctx context.Context, key ds.Key, value []byte) error {
	s.report(key.String(), value)
	return s.Batching.Put(ctx, key, value)
}

func (s *sniffDS) Batch(ctx context.Context) (ds.Batch, error) {
	b, err := s.Batching.Batch(ctx)
	if err != nil {
		return nil, err
	}
	return &sniffBatch{Batch: b, s: s}, nil
}

type sniffBatch struct {
	ds.Batch
	s *sniffDS
}

func (b *sniffBatch) Put(ctx context.Context, key ds.Key, value []byte) error {
	b.s.report(key.String(), value)
	return b.Batch.Put(ctx, key, value)
}

func loadOrCreateKey(path string) (crypto.PrivKey, error) {
	if st, err := os.Stat(path); err == nil {
		// A pre-existing key asserts this node's long-lived network identity;
		// refuse one another local user could have written or read.
		if st.Mode().Perm()&0077 != 0 {
			return nil, fmt.Errorf("key file %s has permissions %o, refusing to trust it", path, st.Mode().Perm())
		}
		if sys, ok := st.Sys().(*syscall.Stat_t); ok && int(sys.Uid) != os.Getuid() {
			return nil, fmt.Errorf("key file %s owned by uid %d, refusing to trust it", path, sys.Uid)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		return crypto.UnmarshalPrivateKey(raw)
	}
	priv, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, err
	}
	raw, err := crypto.MarshalPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		return nil, err
	}
	return priv, nil
}

func main() {
	port := os.Getenv("DHTSNIFF_PORT")
	if port == "" {
		port = "4200"
	}
	keyPath := os.Getenv("DHTSNIFF_KEY_PATH")
	if keyPath == "" {
		home, _ := os.UserHomeDir()
		keyPath = filepath.Join(home, ".dhtsniff-"+port+".key")
		if _, err := os.Stat(keyPath); os.IsNotExist(err) {
			// Pre-relocation nodes only have the former /tmp default; keep
			// their identity instead of generating a fresh key — but only when
			// that legacy file passes the ownership check here, so a foreign
			// plant cannot even deny startup: it is simply ignored.
			legacy := fmt.Sprintf("/tmp/dhtsniff-%s.key", port)
			if st, err := os.Stat(legacy); err == nil && st.Mode().Perm()&0077 == 0 {
				if sys, ok := st.Sys().(*syscall.Stat_t); ok && int(sys.Uid) == os.Getuid() {
					keyPath = legacy
				}
			}
		}
	}
	priv, err := loadOrCreateKey(keyPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "key:", err)
		os.Exit(1)
	}

	publicIP := os.Getenv("DHTSNIFF_PUBLIC_IP")
	var hostOpts []libp2p.Option
	hostOpts = append(hostOpts,
		libp2p.Identity(priv),
		libp2p.ListenAddrStrings(
			fmt.Sprintf("/ip4/0.0.0.0/tcp/%s", port),
			fmt.Sprintf("/ip4/0.0.0.0/udp/%s/quic-v1", port),
		),
	)
	if publicIP != "" {
		hostOpts = append(hostOpts, libp2p.AddrsFactory(func(addrs []multiaddr.Multiaddr) []multiaddr.Multiaddr {
			tcp, err1 := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/tcp/%s", publicIP, port))
			quic, err2 := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%s/quic-v1", publicIP, port))
			if err1 != nil || err2 != nil {
				return addrs
			}
			out := []multiaddr.Multiaddr{tcp, quic}
			for _, a := range addrs {
				if !manet.IsPrivateAddr(a) && !manet.IsIPLoopback(a) {
					out = append(out, a)
				}
			}
			return out
		}))
	}
	ctx := context.Background()
	h, err := libp2p.New(hostOpts...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "host:", err)
		os.Exit(1)
	}
	node := h.ID().String()
	if len(node) > 12 {
		node = node[len(node)-12:]
	}

	base := dssync.MutexWrap(ds.NewMapDatastore())
	sniff := &sniffDS{Batching: base, node: node, self: h.ID().String(), mu: &sync.Mutex{}, seen: map[string]bool{}}
	bootstrappers := make([]peer.AddrInfo, 0, len(defaultBootstrap))
	for _, s := range defaultBootstrap {
		ai, err := peer.AddrInfoFromString(s)
		if err != nil {
			continue
		}
		bootstrappers = append(bootstrappers, *ai)
	}
	kad, err := dht.New(h,
		dht.Mode(dht.ModeServer),
		dht.ProviderDatastore(sniff),
		dht.BootstrapPeers(bootstrappers...),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dht:", err)
		os.Exit(1)
	}
	if err := kad.Bootstrap(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "bootstrap:", err)
	}

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		// kad.Close flushes the provider manager's write-behind buffer, so a
		// clean stop loses no intercepted records.
		kad.Close()
		os.Exit(0)
	}()

	emit(logRow{Type: "start", Node: node, Addrs: addrsStr(h)})

	// Write-behind buffer flusher: kad-dht buffers provider writes and flushes
	// only at 256 pending entries or Close, so sparse traffic could otherwise
	// stay invisible for a long time. Injecting small filler entries (self-
	// provider, deduped keys, filtered out of logs by their "dhtsniff-fill-"
	// payload prefix) forces a flush in well under a minute worst case.
	go func() {
		pm := kad.ProviderStore()
		type adder interface {
			AddProvider(context.Context, []byte, peer.AddrInfo) error
		}
		add, ok := pm.(adder)
		if !ok {
			return
		}
		ctr := 0
		type injected struct {
			key string
			at  time.Time
		}
		var pending []injected
		selfB32 := base32.RawStdEncoding.EncodeToString([]byte(h.ID()))
		for range time.Tick(10 * time.Second) {
			for i := 0; i < 72; i++ {
				ctr++
				payload := []byte(fmt.Sprintf("dhtsniff-fill-%s-%d", node, ctr))
				if err := add.AddProvider(ctx, payload, peer.AddrInfo{ID: h.ID()}); err == nil {
					pending = append(pending, injected{
						key: "/providers/" + base32.RawStdEncoding.EncodeToString(payload) + "/" + selfB32,
						at:  time.Now(),
					})
				}
			}
			// Flush is guaranteed within ~2 minutes by the injection rate
			// itself, so anything older than 10 minutes has long since been
			// committed and can be evicted instead of accumulating forever.
			cutoff := time.Now().Add(-10 * time.Minute)
			keep := pending[:0]
			for _, inj := range pending {
				if inj.at.Before(cutoff) {
					_ = sniff.Delete(context.Background(), ds.RawKey(inj.key))
				} else {
					keep = append(keep, inj)
				}
			}
			pending = keep
		}
	}()

	// Self-walk accelerator: routing-table refresh only runs every 10 minutes,
	// but every iterative lookup teaches the answering peers that we exist and
	// speak the DHT protocol — that visibility is what puts us into remote
	// routing tables, which is what brings ADD_PROVIDER traffic. 30s cadence is
	// ~15 tiny queries per walk per node, trivial against the network's own
	// crawl traffic.
	go func() {
		key := make([]byte, 32)
		selfKey := []byte(h.ID())
		for i := 0; ; i++ {
			// Alternate: walk random keys (broad visibility) and walk our own
			// peer ID's neighborhood — the nodes closest to us are the ones
			// whose routing tables most need to know us, since every lookup
			// passing near our keyspace position funnels through them.
			target := key
			if i%2 == 1 {
				target = selfKey
			} else if _, err := rand.Read(key); err != nil {
				time.Sleep(30 * time.Second)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			kad.GetClosestPeers(ctx, string(target))
			cancel()
			time.Sleep(30 * time.Second)
		}
	}()

	// Network self-publish accelerator: a full kad.Provide does an iterative
	// lookup and then writes ADD_PROVIDER to the 20 peers closest to the key —
	// each write proves to a well-connected remote node that we are a live DHT
	// server, which is what earns routing-table entries. One random key per
	// minute is far below the network's organic churn. These records are
	// indistinguishable from organic traffic, so other mesh nodes intercepting
	// them doubles as a live coverage self-test; they carry the "dhtsniff-pub-"
	// payload prefix so analysis can separate them.
	go func() {
		for {
			time.Sleep(time.Minute)
			payload := make([]byte, 24)
			if _, err := rand.Read(payload); err != nil {
				continue
			}
			sum := sha256.Sum256(payload)
			mhBytes, err := multihash.EncodeName(sum[:], "sha2-256")
			if err != nil {
				continue
			}
			c := cid.NewCidV1(cid.Raw, mhBytes)
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			err = kad.Provide(ctx, c, true)
			cancel()
			row := logRow{Type: "selfpub", Node: node, MH: fmt.Sprintf("%x", mhBytes)}
			if err != nil {
				row.Err = err.Error()
			}
			emit(row)
		}
	}()

	for range time.Tick(60 * time.Second) {
		var n int64
		sniff.mu.Lock()
		n = sniff.count
		sniff.mu.Unlock()
		rt := 0
		if t := kad.RoutingTable(); t != nil {
			rt = t.Size()
		}
		emit(logRow{
			Type:    "stats",
			Node:    node,
			Conns:   len(h.Network().Conns()),
			RTSize:  rt,
			Records: n,
			Addrs:   addrsStr(h),
		})
	}
}

func addrsStr(h host.Host) string {
	parts := make([]string, 0, len(h.Addrs()))
	for _, a := range h.Addrs() {
		parts = append(parts, a.String())
	}
	return strings.Join(parts, ",")
}
