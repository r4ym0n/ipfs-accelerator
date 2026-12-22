// Package engine competes direct Bitswap peers for each requested block.
// The transport accepts replies on inbound streams, as in the original probe.
package engine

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
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

const protocolID = "/ipfs/bitswap/1.2.0"

type source struct {
	addr                   peer.AddrInfo
	wins, misses, attempts atomic.Uint64
	mu                     sync.Mutex
	waiting                map[cid.Cid]map[chan blocks.Block]bool
}
type Network struct {
	h       host.Host
	sources map[peer.ID]*source
}

func Open(addresses []string) (*Network, error) {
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
	n := &Network{sources: map[peer.ID]*source{}}
	for _, a := range infos {
		n.sources[a.ID] = &source{addr: a, waiting: make(map[cid.Cid]map[chan blocks.Block]bool)}
	}
	n.h, err = libp2p.New(libp2p.Identity(key), libp2p.NoListenAddrs, libp2p.DisableRelay())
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
		for _, b := range m.Blocks() {
			src.deliver(b.Cid(), b)
		}
		for _, c := range m.DontHaves() {
			src.misses.Add(1)
			src.deliver(c, nil)
		}
	}
}
func (s *source) deliver(c cid.Cid, b blocks.Block) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.waiting[c] {
		select {
		case ch <- b:
		default:
		}
	}
}
func (n *Network) ask(ctx context.Context, s *source, c cid.Cid) blocks.Block {
	ch := make(chan blocks.Block, 1)
	s.mu.Lock()
	if s.waiting[c] == nil {
		s.waiting[c] = make(map[chan blocks.Block]bool)
	}
	s.waiting[c][ch] = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.waiting[c], ch)
		if len(s.waiting[c]) == 0 {
			delete(s.waiting, c)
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
	st.CloseWrite()
	select {
	case <-ctx.Done():
		return nil
	case b := <-ch:
		return b
	}
}

type result struct {
	block blocks.Block
	id    peer.ID
}

var errNoBlock = errors.New("no direct peer supplied verified block")

func (n *Network) block(ctx context.Context, c cid.Cid) (result, error) {
	p := c.Prefix()
	if p.MhType != 0x12 || p.MhLength != 32 || (c.Type() != cid.Raw && c.Type() != cid.DagProtobuf) {
		return result{}, errors.New("unsupported CID")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan result, len(n.sources))
	for id, s := range n.sources {
		go func() { answers <- result{n.ask(ctx, s, c), id} }()
	}
	for range n.sources {
		select {
		case <-ctx.Done():
			return result{}, ctx.Err()
		case r := <-answers:
			if r.block == nil || len(r.block.RawData()) > maxBytes {
				continue
			}
			got, e := p.Sum(r.block.RawData())
			if e == nil && got.Equals(c) {
				n.sources[r.id].wins.Add(1)
				return r, nil
			}
		}
	}
	return result{}, errNoBlock
}

// Fetch visits only UnixFS files. Process one bounded wave of siblings at a time.
func (n *Network) Fetch(ctx context.Context, root cid.Cid, limit int, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	return n.fetch(ctx, root, limit, false, publish)
}

// The gateway limit applies to decoded file bytes. Allow bounded DAG framing
// and a root in addition to 64 leaves. Warm and RPC budgets count encoded bytes.
func (n *Network) fetch(ctx context.Context, root cid.Cid, limit int, gateway bool, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
	return n.fetchFlow(ctx, root, limit, gateway, nil, publish)
}
func (n *Network) fetchFlow(ctx context.Context, root cid.Cid, limit int, gateway bool, flow <-chan *largeWatch, publish func(blocks.Block) error) ([]blocks.Block, string, error) {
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
	var watch *largeWatch
	var primary peer.ID
	// R208: large gateway reads already have a competing Kubo transfer.
	// Keep the original four-wide scheduler above 4 MiB on that path.
	batchAllowed := os.Getenv("ENABLE_DAG_BATCH") == "1"
	for depth := 0; len(todo) > 0; depth++ {
		if depth > 8 {
			return nil, "", errors.New("depth")
		}
		var next []cid.Cid
		width := 4
		useBatch := depth == 1 && len(todo) >= 3 && batchAllowed
		for _, c := range todo {
			if c.Type() != cid.Raw {
				useBatch = false
				break
			}
		}
		if useBatch {
			width = 8
		}
		for start := 0; start < len(todo); start += width {
			if watch != nil {
				t := time.Now()
				action := watch.beforeWave(ctx, 400*time.Millisecond)
				writeLog.Info("large_flow", "cid", root.String(), "action", action, "wait_ms", time.Since(t).Milliseconds(), "native_bytes", watch.bytes.Load(), "accepted_bytes", total)
				switch action {
				case "native_complete", "canceled":
					return nil, "", context.Canceled
				case "native_failed":
					watch = nil
				}
			}
			part := todo[start:min(start+width, len(todo))]
			ready := make(chan batchReply, len(part))
			if useBatch {
				id, _ := peer.Decode(winner)
				go n.batch(ctx, part, id, 180*time.Millisecond, n.requestBatch, ready)
			} else if primary != "" {
				go n.batch(ctx, part, primary, 550*time.Millisecond, n.sendSingles, ready)
			} else {
				for _, c := range part {
					go func() { r, e := n.block(ctx, c); ready <- batchReply{c, r, e} }()
				}
			}
			for range part {
				x := <-ready
				if x.err != nil {
					return nil, "", x.err
				}
				c, b := x.c, x.r.block
				if c.Equals(root) {
					winner = x.r.id.String()
				}
				total += len(b.RawData())
				if total > encodedLimit {
					return nil, "", errors.New("size")
				}
				found[c] = b
				if c.Type() == cid.DagProtobuf {
					nd, e := dag.DecodeProtobuf(b.RawData())
					if e != nil {
						return nil, "", e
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
						return nil, "", errors.New("unsupported file")
					}
					if gateway && depth == 0 && f.FileSize() > maxBytes {
						batchAllowed = false
						if flow != nil {
							select {
							case watch = <-flow:
								primary = x.r.id
							case <-ctx.Done():
								return nil, "", ctx.Err()
							case <-time.After(25 * time.Millisecond):
							}
						}
					}
					if len(nd.Links()) > 64 {
						return nil, "", errors.New("too many links")
					}
					for _, l := range nd.Links() {
						if !supported(l.Cid) || depth == 8 {
							return nil, "", errors.New("unsupported child")
						}
						if !seen[l.Cid] {
							seen[l.Cid] = true
							next = append(next, l.Cid)
						}
					}
					if len(seen) > maxNodes {
						return nil, "", errors.New("too many blocks")
					}
				}
				if e := publish(b); e != nil {
					return nil, "", e
				}
			}
		}
		todo = next
	}
	ordered, err := validateLimit(root, found, limit)
	return ordered, winner, err
}
