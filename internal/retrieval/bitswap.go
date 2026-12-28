// Package retrieval competes direct Bitswap peers for each requested block.
// The transport accepts replies on inbound streams, as in the original probe.
package retrieval

import (
	"context"
	"encoding/pem"
	"errors"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	dag "github.com/ipfs/boxo/ipld/merkledag"
	unixfs "github.com/ipfs/boxo/ipld/unixfs"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	mh "github.com/multiformats/go-multihash"
)

const protocolID = "/ipfs/bitswap/1.2.0"

// Adaptive batching pays off when the root round trip is already slow.
// Fast root providers keep the lower-latency per-block race.
const dagBatchAdaptiveRootLatency = 100 * time.Millisecond

type source struct {
	health                          providerHealth
	addr                            peer.AddrInfo
	observeOnly, dynamic            bool
	wins, misses, attempts          atomic.Uint64
	wants, cancelsSent, activations atomic.Uint64
	mu                              sync.Mutex
	waiting                         map[cid.Cid]map[chan blocks.Block]*TransferStats
	wantRefs                        map[cid.Cid]int
}
type Network struct {
	adaptive bool
	h        host.Host
	bw       *metrics.BandwidthCounter
	sources  map[peer.ID]*source
	wantFeed bool

	wantMu       sync.Mutex
	wantQueue    []WantSignal
	wantSeen     map[string]time.Time
	wantLatest   map[string]time.Time
	wantNotify   chan struct{}
	wantDropped  atomic.Uint64
	wantFiltered atomic.Uint64
}

func Open(addresses []string) (*Network, error) {
	return OpenObserved(addresses, nil, nil)
}

// OpenObserved keeps observation-only peers connected without adding them to
// outbound races. Dynamic peers are also observation-only until an exact
// inbound want makes them eligible for that CID's race.
func OpenObserved(addresses, observeAddresses, dynamicAddresses []string) (*Network, error) {
	// One ephemeral identity for this process. Never persist it.
	raw, err := exec.Command("openssl", "genrsa", "-traditional", "2048").Output()
	if err != nil {
		return nil, err
	}
	p, _ := pem.Decode(raw)
	if p == nil {
		return nil, errors.New("identity unavailable")
	}
	key, err := crypto.UnmarshalRsaPrivateKey(p.Bytes)
	if err != nil {
		return nil, err
	}
	infos, err := parsePeers(addresses)
	if err != nil {
		return nil, err
	}
	observeOnly := map[peer.ID]bool{}
	dynamic := map[peer.ID]bool{}
	addObserved := func(peerInfos map[peer.ID]peer.AddrInfo, dynamicRole bool) error {
		for id, a := range peerInfos {
			if existing, exists := infos[id]; exists {
				if observeOnly[id] {
					seen := map[string]bool{}
					for _, addr := range existing.Addrs {
						seen[addr.String()] = true
					}
					for _, addr := range a.Addrs {
						if !seen[addr.String()] {
							existing.Addrs = append(existing.Addrs, addr)
						}
					}
					infos[id] = existing
					if dynamicRole {
						dynamic[id] = true
					}
				}
				continue
			}
			if len(infos) >= 6 {
				return errors.New("maximum 6 accelerator peers including observation-only or dynamic peers")
			}
			infos[id] = a
			observeOnly[id] = true
			dynamic[id] = dynamicRole
		}
		return nil
	}
	if len(observeAddresses) > 0 {
		observeInfos, err := parsePeers(observeAddresses)
		if err != nil {
			return nil, err
		}
		if err := addObserved(observeInfos, false); err != nil {
			return nil, err
		}
	}
	if len(dynamicAddresses) > 0 {
		dynamicInfos, err := parsePeers(dynamicAddresses)
		if err != nil {
			return nil, err
		}
		if err := addObserved(dynamicInfos, true); err != nil {
			return nil, err
		}
	}
	bw := metrics.NewBandwidthCounter()
	n := &Network{adaptive: os.Getenv("ENGINE_PROVIDER_RACE") != "0", wantFeed: os.Getenv("INTAKE_WANTFEED_ENABLED") == "1" && os.Getenv("ENABLE_FEED") != "0", sources: map[peer.ID]*source{}, bw: bw}
	for _, a := range infos {
		n.sources[a.ID] = &source{addr: a, observeOnly: observeOnly[a.ID], dynamic: dynamic[a.ID], waiting: make(map[cid.Cid]map[chan blocks.Block]*TransferStats)}
	}
	n.h, err = libp2p.New(libp2p.Identity(key), libp2p.NoListenAddrs, libp2p.DisableRelay(), libp2p.BandwidthReporter(bw))
	if err != nil {
		return nil, err
	}
	n.h.SetStreamHandler(protocolID, n.receive)
	return n, nil
}
func (n *Network) Close() error { return n.h.Close() }
func (n *Network) receive(s network.Stream) {
	defer s.Close()
	src := n.sources[s.Conn().RemotePeer()]
	if src == nil {
		return
	}
	for {
		s.SetReadDeadline(time.Now().Add(2 * time.Minute))
		m, _, err := msg.FromNet(s)
		if err != nil {
			return
		}
		for _, e := range m.Wantlist() {
			if !e.Cancel && Supported(e.Cid) {
				n.noteWant(s.Conn().RemotePeer(), e.Cid, e.WantType.String())
			}
		}
		for _, b := range m.Blocks() {
			src.deliver(b.Cid(), b)
		}
		for _, c := range m.DontHaves() {
			src.misses.Add(1)
			src.deliver(c, nil)
		}
	}
}
func (s *source) addWant(c cid.Cid) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wantRefs == nil {
		s.wantRefs = map[cid.Cid]int{}
	}
	s.wantRefs[c]++
}

func (s *source) dropWant(c cid.Cid) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wantRefs[c] <= 1 {
		delete(s.wantRefs, c)
		return true
	}
	s.wantRefs[c]--
	return false
}

func cidAlias(c cid.Cid) (cid.Cid, bool) {
	if c.Type() != cid.DagProtobuf {
		return cid.Cid{}, false
	}
	switch c.Version() {
	case 0:
		return cid.NewCidV1(cid.DagProtobuf, c.Hash()), true
	case 1:
		decoded, err := mh.Decode(c.Hash())
		if err != nil || decoded.Code != mh.SHA2_256 || decoded.Length != 32 {
			return cid.Cid{}, false
		}
		return cid.NewCidV0(c.Hash()), true
	}
	return cid.Cid{}, false
}

func (s *source) deliver(c cid.Cid, b blocks.Block) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sent := map[chan blocks.Block]bool{}
	deliverKey := func(key cid.Cid) {
		for ch, stats := range s.waiting[key] {
			if sent[ch] {
				continue
			}
			sent[ch] = true
			if b != nil {
				stats.add(s.addr.ID, len(b.RawData()))
			}
			select {
			case ch <- b:
			default:
			}
		}
	}
	deliverKey(c)
	if alias, ok := cidAlias(c); ok {
		deliverKey(alias)
	}
}

// sendCancel is best-effort and uses a fresh short-lived stream because the
// original request stream is half-closed after its wantlist is sent.
func (n *Network) sendCancel(s *source, ids ...cid.Cid) {
	if len(ids) == 0 || os.Getenv("ENGINE_PROVIDER_CANCEL") == "0" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if n.h.Connect(ctx, s.addr) != nil {
		return
	}
	st, err := n.h.NewStream(ctx, s.addr.ID, protocolID)
	if err != nil {
		return
	}
	defer st.Close()
	st.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
	m := msg.New(false)
	for _, c := range ids {
		m.Cancel(c)
	}
	if m.ToNetV1(st) == nil {
		s.cancelsSent.Add(uint64(len(ids)))
		st.CloseWrite()
	}
}
func (n *Network) ask(ctx context.Context, s *source, c cid.Cid) blocks.Block {
	ch := make(chan blocks.Block, 1)
	s.mu.Lock()
	if s.waiting[c] == nil {
		s.waiting[c] = make(map[chan blocks.Block]*TransferStats)
	}
	s.waiting[c][ch] = transferStatsFrom(ctx)
	s.mu.Unlock()
	s.addWant(c)
	canceled := false
	terminal := false
	wantSent := false
	cleanup := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.waiting[c], ch)
		if len(s.waiting[c]) == 0 {
			delete(s.waiting, c)
		}
	}
	defer func() {
		if s.dropWant(c) && wantSent && !terminal {
			n.sendCancel(s, c)
		}
		if canceled {
			time.AfterFunc(150*time.Millisecond, cleanup)
		} else {
			cleanup()
		}
	}()
	if n.h.Connect(ctx, s.addr) != nil {
		return nil
	}
	st, e := n.h.NewStream(ctx, s.addr.ID, protocolID)
	if e != nil {
		return nil
	}
	defer st.Close()
	if deadline, ok := ctx.Deadline(); ok {
		st.SetWriteDeadline(deadline)
	}
	m := msg.New(false)
	m.AddEntry(c, 1, pb.Message_Wantlist_Block, true)
	if m.ToNetV1(st) != nil {
		return nil
	}
	wantSent = true
	st.CloseWrite()
	select {
	case <-ctx.Done():
		canceled = true
		st.Reset()
		return nil
	case b := <-ch:
		terminal = true
		return b
	}
}

// BlockResult is a verified block plus the peer that supplied it.
type BlockResult struct {
	Block blocks.Block
	ID    peer.ID
}

// ErrNoBlock marks exhaustion of direct providers without a verified block.
var ErrNoBlock = errors.New("no direct peer supplied verified block")

// Block fetches and verifies one block from ranked direct providers.
func (n *Network) Block(ctx context.Context, c cid.Cid) (BlockResult, error) {
	p := c.Prefix()
	if p.MhType != 0x12 || p.MhLength != 32 || (c.Type() != cid.Raw && c.Type() != cid.DagProtobuf) {
		return BlockResult{}, errors.New("unsupported CID")
	}
	return n.raceProviders(ctx, c, 45*time.Millisecond, n.ask)
}

// Fetch visits only UnixFS files. Process one bounded wave of siblings at a time.
func (n *Network) Fetch(ctx context.Context, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	return n.fetch(ctx, root, limit, false, publish)
}

// FetchGateway uses the gateway DAG framing budget while preserving the same verified retrieval path.
func (n *Network) FetchGateway(ctx context.Context, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	return n.fetch(ctx, root, limit, true, publish)
}

// The gateway limit applies to decoded file bytes. Allow bounded DAG framing
// and a root in addition to 64 leaves. Warm and RPC budgets count encoded bytes.
func (n *Network) fetch(ctx context.Context, root cid.Cid, limit int, gateway bool, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	encodedLimit, maxNodes := limit, 64
	if gateway && root.Type() == cid.DagProtobuf {
		encodedLimit += 65536
		maxNodes++
	}
	todo := []cid.Cid{root}
	seen := map[cid.Cid]bool{root: true}
	found := make(map[cid.Cid]blocks.Block)
	total := 0
	var winner string
	started := time.Now()
	var rootLatency time.Duration
	batchMode := os.Getenv("ENABLE_DAG_BATCH")
	if batchMode == "" {
		batchMode = "auto"
	}
	// R208: large gateway reads already have a competing Kubo transfer.
	// Keep batching off above 4 MiB on that path.
	batchAllowed := batchMode == "1" || batchMode == "auto"
	for depth := 0; len(todo) > 0; depth++ {
		if depth > 8 {
			return nil, "", errors.New("depth")
		}
		var next []cid.Cid
		width := 8
		useBatch := depth == 1 && len(todo) >= 3 && batchAllowed &&
			(batchMode == "1" || rootLatency >= dagBatchAdaptiveRootLatency)
		for _, c := range todo {
			if c.Type() != cid.Raw {
				useBatch = false
				break
			}
		}
		accept := func(x batchReply) error {
			if x.err != nil {
				return x.err
			}
			c, b := x.c, x.r.Block
			if c.Equals(root) {
				winner = x.r.ID.String()
				if depth == 0 {
					rootLatency = time.Since(started)
				}
			}
			total += len(b.RawData())
			if total > encodedLimit {
				return errors.New("size")
			}
			found[c] = b
			if c.Type() == cid.DagProtobuf {
				nd, e := dag.DecodeProtobuf(b.RawData())
				if e != nil {
					return e
				}
				f, e := unixfs.FSNodeFromBytes(nd.Data())
				if depth == 0 && e == nil {
					if f.Type() == unixfs.TFile || f.Type() == unixfs.TRaw {
						writeLog.Info("unixfs_root", "cid", root.String(), "file_bytes", f.FileSize(), "root_bytes", len(b.RawData()), "links", len(nd.Links()), "over_limit", f.FileSize() > uint64(limit))
					} else {
						writeLog.Info("unixfs_root", "cid", root.String(), "type", f.Type().String(), "links", len(nd.Links()))
					}
				}
				if e != nil || (f.Type() != unixfs.TFile && f.Type() != unixfs.TRaw) || f.FileSize() > uint64(limit) {
					return errors.New("unsupported file")
				}
				if gateway && depth == 0 && f.FileSize() > MaxBytes {
					batchAllowed = false
				}
				if len(nd.Links()) > 64 {
					return errors.New("too many links")
				}
				for _, l := range nd.Links() {
					if !Supported(l.Cid) || depth == 8 {
						return errors.New("unsupported child")
					}
					if !seen[l.Cid] {
						seen[l.Cid] = true
						next = append(next, l.Cid)
					}
				}
				if len(seen) > maxNodes {
					return errors.New("too many blocks")
				}
			}
			return publish(b)
		}
		if useBatch {
			for start := 0; start < len(todo); start += width {
				part := todo[start:min(start+width, len(todo))]
				ready := make(chan batchReply, len(part))
				id, _ := peer.Decode(winner)
				go n.batch(ctx, part, id, 180*time.Millisecond, n.requestBatch, ready)
				for range part {
					if err := accept(<-ready); err != nil {
						return nil, "", err
					}
				}
			}
		} else {
			ready := make(chan batchReply, len(todo))
			active, launched := 0, 0
			for launched < len(todo) || active > 0 {
				for launched < len(todo) && active < width {
					c := todo[launched]
					launched++
					active++
					go func() { r, e := n.Block(ctx, c); ready <- batchReply{c, r, e} }()
				}
				x := <-ready
				active--
				if err := accept(x); err != nil {
					return nil, "", err
				}
			}
		}
		todo = next
	}
	ordered, err := ValidateLimit(root, found, limit)
	return ordered, winner, err
}
