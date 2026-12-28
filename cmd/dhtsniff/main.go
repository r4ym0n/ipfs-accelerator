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
	count int64
	mu    *sync.Mutex
}

// report logs one provider record. The DHT key carries only the multihash, so
// the codec is unknowable here: emit both candidate CID forms and let consumers
// match on the multihash. The datastore value written by kad-dht's provider
// manager is the receipt time (varint unixnano) captured at ADD_PROVIDER
// arrival, so decoding it yields the true arrival time regardless of how long
// the record sat in the write-behind buffer.
func (s *sniffDS) report(key string, value []byte) {
	mhb, provider, ok := provKeyToParts(key)
	if !ok {
		return
	}
	mh, err := multihash.Cast(mhb)
	if err != nil {
		return
	}
	row := logRow{Type: "provider", Node: s.node, MH: fmt.Sprintf("%x", mhb), Provider: provider}
	row.CIDV1Raw = cid.NewCidV1(cid.Raw, mh).String()
	if len(mhb) == 34 && mhb[0] == 0x12 && mhb[1] == 0x20 {
		row.CIDV0 = cid.NewCidV0(mh).String()
	}
	if ns, n := binary.Varint(value); n > 0 && ns > 0 {
		row.ArriveMs = time.Unix(0, ns).UnixMilli()
	}
	s.mu.Lock()
	s.count++
	s.mu.Unlock()
	emit(row)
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
	sniff := &sniffDS{Batching: base, node: node, mu: &sync.Mutex{}}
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
