// want_observer records inbound Bitswap wantlists and optionally probes matching targets.
// It is an isolated research tool: it never writes blocks and never responds with content.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	msg "github.com/ipfs/boxo/bitswap/message"
	"github.com/ipfs/boxo/bitswap/message/pb"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/multiformats/go-multiaddr"
)

const defaultPeers = "/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/Qmdv6yNikmUWUWXufLJLRNkv6Y9sY5cmgeX5RVWA4WNMz4,/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ,/dns4/bitswap.filebase.io/tcp/443/wss/p2p/12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH"

var protocols = []protocol.ID{
	"/ipfs/bitswap/1.2.0",
	"/ipfs/bitswap/1.1.0",
	"/ipfs/bitswap/1.0.0",
}

type writer struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (w *writer) emit(row map[string]any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	row["t"] = time.Now().UTC().UnixNano() / 1e6
	_ = w.enc.Encode(row)
}

type source struct {
	addr    peer.AddrInfo
	mu      sync.Mutex
	waiting map[cid.Cid]map[chan blocks.Block]bool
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

type observer struct {
	h         host.Host
	w         *writer
	sources   map[peer.ID]*source
	sourcesMu sync.RWMutex
	probeCh   chan struct{}

	mu         sync.RWMutex
	targets    map[cid.Cid]bool
	wantPeers  map[cid.Cid]map[peer.ID]bool
	probeOn    bool
	trackWants bool

	probeMu    sync.Mutex
	probed     map[string]bool
	probeLocks map[string]*sync.Mutex
}

func (o *observer) sourceFor(id peer.ID, addr peer.AddrInfo) *source {
	o.sourcesMu.RLock()
	src := o.sources[id]
	o.sourcesMu.RUnlock()
	if src != nil {
		return src
	}
	src = &source{addr: addr, waiting: make(map[cid.Cid]map[chan blocks.Block]bool)}
	o.sourcesMu.Lock()
	if existing := o.sources[id]; existing != nil {
		o.sourcesMu.Unlock()
		return existing
	}
	o.sources[id] = src
	o.sourcesMu.Unlock()
	return src
}

func (o *observer) deliver(remote peer.ID, m msg.BitSwapMessage) {
	o.sourcesMu.RLock()
	src := o.sources[remote]
	o.sourcesMu.RUnlock()
	if src == nil {
		return
	}
	for _, b := range m.Blocks() {
		src.deliver(b.Cid(), b)
	}
	for _, c := range m.DontHaves() {
		src.deliver(c, nil)
	}
}

func (o *observer) noteWant(remote peer.ID, c cid.Cid) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.wantPeers[c] == nil {
		o.wantPeers[c] = make(map[peer.ID]bool)
	}
	o.wantPeers[c][remote] = true
}

func (o *observer) isTarget(c cid.Cid) bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.targets[c]
}

func (o *observer) watchTargets(ctx context.Context, path string) {
	if path == "" {
		return
	}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.loadTargets(path)
		}
	}
}

func (o *observer) loadTargets(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 65536), 1<<20)
	for scanner.Scan() {
		var row map[string]any
		if json.Unmarshal(scanner.Bytes(), &row) != nil {
			continue
		}
		var cids []string
		if row["kind"] == "event" {
			if x, _ := row["metadata_cid"].(string); x != "" {
				cids = append(cids, x)
			}
		} else if row["kind"] == "metadata" && row["status"] == "ok" {
			if x, _ := row["image_cid"].(string); x != "" {
				cids = append(cids, x)
			}
		}
		for _, text := range cids {
			c, err := cid.Decode(text)
			if err != nil {
				continue
			}
			o.mu.Lock()
			newTarget := !o.targets[c]
			o.targets[c] = true
			o.mu.Unlock()
			if newTarget {
				o.w.emit(map[string]any{"kind": "target", "cid": c.String()})
				o.mu.RLock()
				interested := make([]peer.ID, 0, len(o.wantPeers[c]))
				for id := range o.wantPeers[c] {
					interested = append(interested, id)
				}
				o.mu.RUnlock()
				for _, id := range interested {
					o.w.emit(map[string]any{"kind": "target_match", "remote_peer": id.String(), "cid": c.String(), "trigger": "target_discovered"})
					if o.probeOn {
						go o.probe(context.Background(), id, c, "target_discovered")
					}
				}
			}
		}
	}
}

func (o *observer) match(remote peer.ID, c cid.Cid, cancel bool) {
	if !o.isTarget(c) {
		return
	}
	trigger := "want"
	if cancel {
		trigger = "cancel"
	}
	o.w.emit(map[string]any{"kind": "target_match", "remote_peer": remote.String(), "cid": c.String(), "trigger": trigger})
	if o.probeOn {
		go o.probe(context.Background(), remote, c, trigger)
	}
}

func (o *observer) probe(ctx context.Context, remote peer.ID, c cid.Cid, trigger string) {
	key := remote.String() + "|" + c.String()
	o.probeMu.Lock()
	if o.probed[key] {
		o.probeMu.Unlock()
		return
	}
	keyMu := o.probeLocks[key]
	if keyMu == nil {
		keyMu = &sync.Mutex{}
		o.probeLocks[key] = keyMu
	}
	o.probeMu.Unlock()

	keyMu.Lock()
	defer keyMu.Unlock()
	o.probeMu.Lock()
	if o.probed[key] {
		o.probeMu.Unlock()
		return
	}
	o.probeMu.Unlock()
	select {
	case o.probeCh <- struct{}{}:
		o.probeMu.Lock()
		o.probed[key] = true
		o.probeMu.Unlock()
		defer func() { <-o.probeCh }()
	default:
		return
	}

	o.sourcesMu.RLock()
	src := o.sources[remote]
	o.sourcesMu.RUnlock()
	if src == nil {
		return
	}
	started := time.Now()
	pctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	b, err := o.ask(pctx, src, c)
	cancel()
	row := map[string]any{
		"kind":        "probe_result",
		"remote_peer": remote.String(),
		"cid":         c.String(),
		"trigger":     trigger,
		"latency_ms":  time.Since(started).Milliseconds(),
	}
	switch {
	case err != nil:
		row["result"] = "error"
		row["error"] = err.Error()
	case b == nil:
		row["result"] = "dont_have"
	default:
		got, sumErr := c.Prefix().Sum(b.RawData())
		if sumErr != nil || !got.Equals(c) {
			row["result"] = "bad_block"
		} else {
			row["result"] = "block"
			row["bytes"] = len(b.RawData())
		}
	}
	o.w.emit(row)
}

func (o *observer) ask(ctx context.Context, src *source, c cid.Cid) (blocks.Block, error) {
	ch := make(chan blocks.Block, 1)
	src.mu.Lock()
	if src.waiting[c] == nil {
		src.waiting[c] = make(map[chan blocks.Block]bool)
	}
	src.waiting[c][ch] = true
	src.mu.Unlock()
	defer func() {
		src.mu.Lock()
		defer src.mu.Unlock()
		delete(src.waiting[c], ch)
		if len(src.waiting[c]) == 0 {
			delete(src.waiting, c)
		}
	}()
	if err := o.h.Connect(ctx, src.addr); err != nil {
		return nil, err
	}
	var st network.Stream
	var err error
	for _, proto := range protocols {
		st, err = o.h.NewStream(ctx, src.addr.ID, proto)
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	defer st.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = st.SetWriteDeadline(deadline)
	}
	m := msg.New(false)
	m.AddEntry(c, 1, pb.Message_Wantlist_Block, true)
	if err := m.ToNetV1(st); err != nil {
		return nil, err
	}
	_ = st.CloseWrite()
	go readResponses(st, src)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case b := <-ch:
		return b, nil
	}
}

func readResponses(s network.Stream, src *source) {
	for {
		m, _, err := msg.FromNet(s)
		if err != nil {
			return
		}
		for _, b := range m.Blocks() {
			src.deliver(b.Cid(), b)
		}
		for _, c := range m.DontHaves() {
			src.deliver(c, nil)
		}
	}
}

func parsePeers(spec string) ([]peer.AddrInfo, error) {
	byID := map[peer.ID]*peer.AddrInfo{}
	var order []peer.ID
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		a, err := peer.AddrInfoFromString(part)
		if err != nil || len(a.Addrs) == 0 {
			return nil, fmt.Errorf("invalid peer multiaddr %q", part)
		}
		x := byID[a.ID]
		if x == nil {
			x = &peer.AddrInfo{ID: a.ID}
			byID[a.ID] = x
			order = append(order, a.ID)
		}
		x.Addrs = append(x.Addrs, a.Addrs...)
	}
	out := make([]peer.AddrInfo, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

func (o *observer) observeStream(proto protocol.ID, s network.Stream) {
	defer s.Close()
	remoteID := s.Conn().RemotePeer()
	remote := remoteID.String()
	o.sourceFor(remoteID, peer.AddrInfo{ID: remoteID, Addrs: []multiaddr.Multiaddr{s.Conn().RemoteMultiaddr()}})
	base := map[string]any{
		"remote_peer":  remote,
		"remote_addr":  s.Conn().RemoteMultiaddr().String(),
		"local_peer":   s.Conn().LocalPeer().String(),
		"protocol":     string(proto),
		"stream_open":  true,
		"direction":    "inbound_stream",
		"conn_inbound": s.Conn().Stat().Direction == network.DirInbound,
	}
	o.w.emit(base)
	for {
		_ = s.SetReadDeadline(time.Now().Add(2 * time.Minute))
		m, _, err := msg.FromNet(s)
		if err != nil {
			o.w.emit(map[string]any{
				"kind":        "stream_end",
				"remote_peer": remote,
				"protocol":    string(proto),
				"error":       err.Error(),
			})
			return
		}
		o.deliver(remoteID, m)
		entries := m.Wantlist()
		blocks := m.Blocks()
		haves := m.Haves()
		dontHaves := m.DontHaves()
		o.w.emit(map[string]any{
			"kind":          "message",
			"remote_peer":   remote,
			"protocol":      string(proto),
			"full":          m.Full(),
			"want_entries":  len(entries),
			"blocks":        len(blocks),
			"haves":         len(haves),
			"dont_haves":    len(dontHaves),
			"pending_bytes": m.PendingBytes(),
			"message_bytes": m.Size(),
		})
		for _, e := range entries {
			o.w.emit(map[string]any{
				"kind":           "want",
				"remote_peer":    remote,
				"protocol":       string(proto),
				"cid":            e.Cid.String(),
				"priority":       e.Priority,
				"want_type":      e.WantType.String(),
				"cancel":         e.Cancel,
				"send_dont_have": e.SendDontHave,
				"full":           m.Full(),
			})
			if !e.Cancel && o.trackWants {
				o.noteWant(remoteID, e.Cid)
			}
			o.match(remoteID, e.Cid, e.Cancel)
		}
		for _, c := range haves {
			o.w.emit(map[string]any{"kind": "have", "remote_peer": remote, "protocol": string(proto), "cid": c.String()})
		}
		for _, c := range dontHaves {
			o.w.emit(map[string]any{"kind": "dont_have", "remote_peer": remote, "protocol": string(proto), "cid": c.String()})
		}
	}
}

func maintain(ctx context.Context, h host.Host, w *writer, info peer.AddrInfo) {
	lastErr := time.Time{}
	for {
		if ctx.Err() != nil {
			return
		}
		conn := h.Network().Connectedness(info.ID)
		if conn != network.Connected {
			cctx, cancel := context.WithTimeout(ctx, 12*time.Second)
			err := h.Connect(cctx, info)
			cancel()
			if err != nil {
				if time.Since(lastErr) > 25*time.Second {
					lastErr = time.Now()
					w.emit(map[string]any{"kind": "connect_error", "remote_peer": info.ID.String(), "error": err.Error()})
				}
			} else {
				w.emit(map[string]any{"kind": "connected", "remote_peer": info.ID.String()})
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func main() {
	outPath := flag.String("out", "", "JSONL output path (required)")
	targetsPath := flag.String("targets", "", "optional live JSONL event output; matching CIDs trigger read-only probes")
	peerSpec := flag.String("peers", defaultPeers, "comma separated peer multiaddrs; empty disables outbound peering")
	seconds := flag.Int("seconds", 0, "stop after N seconds; 0 runs until signal")
	listen := flag.String("listen", "", "optional libp2p listen multiaddr, for example /ip4/0.0.0.0/tcp/4101")
	probe := flag.Bool("probe", true, "send bounded read-only want-block probes after target matches")
	flag.Parse()
	if *outPath == "" {
		log.Fatal("specify -out")
	}
	peers, err := parsePeers(*peerSpec)
	if err != nil {
		log.Fatal(err)
	}
	out, err := os.OpenFile(*outPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		log.Fatal(err)
	}
	defer out.Close()
	w := &writer{enc: json.NewEncoder(out)}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(*seconds)*time.Second)
		defer cancel()
	}
	opts := []libp2p.Option{libp2p.DisableRelay()}
	if *listen == "" {
		opts = append(opts, libp2p.NoListenAddrs)
	} else {
		opts = append(opts, libp2p.ListenAddrStrings(*listen))
	}
	h, err := libp2p.New(opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer h.Close()
	o := &observer{
		h:          h,
		w:          w,
		sources:    make(map[peer.ID]*source),
		probeCh:    make(chan struct{}, 6),
		targets:    make(map[cid.Cid]bool),
		wantPeers:  make(map[cid.Cid]map[peer.ID]bool),
		probed:     make(map[string]bool),
		probeLocks: make(map[string]*sync.Mutex),
		probeOn:    *probe,
		trackWants: *targetsPath != "",
	}
	for _, info := range peers {
		o.sources[info.ID] = &source{addr: info, waiting: make(map[cid.Cid]map[chan blocks.Block]bool)}
	}
	for _, proto := range protocols {
		p := proto
		h.SetStreamHandler(p, func(s network.Stream) { o.observeStream(p, s) })
	}
	w.emit(map[string]any{"kind": "start", "local_peer": h.ID().String(), "listen": *listen, "configured_peers": len(peers), "targets": *targetsPath})
	for _, info := range peers {
		go maintain(ctx, h, w, info)
	}
	go o.watchTargets(ctx, *targetsPath)
	<-ctx.Done()
	w.emit(map[string]any{"kind": "stop", "connected_peers": len(h.Network().Peers()), "targets": len(o.targets)})
	log.Printf("want_observer stopped local=%s connected=%d", h.ID(), len(h.Network().Peers()))
}
