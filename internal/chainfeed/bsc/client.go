// Package bsc implements the accelerator's lightweight BSC NewBlock consumer.
package bsc

import (
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/lru"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	"github.com/ethereum/go-ethereum/p2p/nat"
)

const seenBlocksSize = 8192

// BlockEvent describes one full NewBlock arrival.
type BlockEvent struct {
	Number     uint64
	Hash       common.Hash
	Peer       enode.ID
	PeerName   string
	First      bool
	ReceivedAt time.Time
	BlockTime  time.Time
	Block      *types.Block
}

// Stats summarizes the consumer transport.
type Stats struct {
	BlocksIn      atomic.Uint64
	BlocksNew     atomic.Uint64
	BlocksInvalid atomic.Uint64
	Announces     atomic.Uint64
}

// Client is a consumer-only eth/68 peer. It does not execute blocks, relay
// transactions, or serve chain data; it validates and surfaces full NewBlock messages.
type Client struct {
	network    *Network
	chain      *chainView
	forkFilter forkid.Filter
	verify     bool
	onBlock    func(BlockEvent)

	seenBlocks *knownSet
	stats      Stats

	peersMu sync.RWMutex
	peers   map[enode.ID]*peer
}

func NewClient(network *Network, verify bool, onBlock func(BlockEvent)) (*Client, error) {
	if network == nil {
		return nil, errors.New("network not set")
	}
	c := &Client{
		network:    network,
		chain:      newChainView(network),
		verify:     verify,
		onBlock:    onBlock,
		seenBlocks: newKnownSet(seenBlocksSize),
		peers:      make(map[enode.ID]*peer),
	}
	c.forkFilter = forkid.NewFilter(c.chain)
	return c, nil
}

// Protocols returns the eth/68 protocol spoken by the consumer.
func (c *Client) Protocols() []p2p.Protocol {
	return []p2p.Protocol{{
		Name:    "eth",
		Version: ethVersionWire,
		Length:  17,
		Run:     c.runPeer,
		NodeInfo: func() interface{} {
			head, td := c.chain.Head()
			return map[string]interface{}{
				"network": c.network.NetworkID,
				"head":    head.Hash(),
				"number":  head.Number,
				"td":      td,
			}
		},
		Attributes: []enr.Entry{c.ENREntry()},
	}}
}

func (c *Client) ENREntry() enr.Entry { return &enrEntry{ForkID: c.chain.forkID()} }

func (c *Client) NodeFilter() func(*enode.Node) bool {
	return func(n *enode.Node) bool {
		var entry enrEntry
		if err := n.Load(&entry); err != nil {
			return false
		}
		return c.forkFilter(entry.ForkID) == nil
	}
}

// Options configures the devp2p server.
type Options struct {
	Name        string
	Key         *ecdsa.PrivateKey
	ListenAddr  string
	NAT         string
	MaxPeers    int
	NoDiscovery bool
	Bootnodes   []*enode.Node
	Static      []*enode.Node
	Trusted     []*enode.Node
}

// Start launches a devp2p server for the consumer.
func Start(c *Client, o Options) (*p2p.Server, error) {
	natm, err := nat.Parse(o.NAT)
	if err != nil {
		return nil, fmt.Errorf("invalid nat %q: %w", o.NAT, err)
	}
	protos := c.Protocols()
	var mix *enode.FairMix
	if !o.NoDiscovery {
		mix = enode.NewFairMix(100 * time.Millisecond)
		for i := range protos {
			protos[i].DialCandidates = mix
		}
	}
	srv := &p2p.Server{Config: p2p.Config{
		PrivateKey:     o.Key,
		Name:           o.Name,
		MaxPeers:       o.MaxPeers,
		ListenAddr:     o.ListenAddr,
		NAT:            natm,
		NoDiscovery:    o.NoDiscovery,
		DiscoveryV4:    !o.NoDiscovery,
		BootstrapNodes: o.Bootnodes,
		StaticNodes:    o.Static,
		TrustedNodes:   o.Trusted,
		Protocols:      protos,
	}}
	if err := srv.Start(); err != nil {
		return nil, err
	}
	if mix != nil && srv.DiscoveryV4() != nil {
		mix.AddSource(enode.Filter(srv.DiscoveryV4().RandomNodes(), c.NodeFilter()))
	}
	return srv, nil
}

func (c *Client) runPeer(pp *p2p.Peer, rw p2p.MsgReadWriter) error {
	p := &peer{Peer: pp, rw: rw}
	if err := c.handshake(p); err != nil {
		log.Debug("BSC handshake failed", "peer", pp.ID(), "name", pp.Fullname(), "err", err)
		return err
	}
	if err := c.register(p); err != nil {
		return err
	}
	defer c.unregister(p)
	log.Info("BSC peer connected", "id", pp.ID().TerminalString(), "name", pp.Fullname(), "addr", pp.RemoteAddr(), "inbound", pp.Inbound())
	for {
		if err := c.handleMsg(p); err != nil {
			log.Debug("BSC peer dropped", "id", pp.ID().TerminalString(), "err", err)
			return err
		}
	}
}

func (c *Client) register(p *peer) error {
	c.peersMu.Lock()
	defer c.peersMu.Unlock()
	if _, ok := c.peers[p.ID()]; ok {
		return p2p.DiscAlreadyConnected
	}
	c.peers[p.ID()] = p
	return nil
}

func (c *Client) unregister(p *peer) {
	c.peersMu.Lock()
	delete(c.peers, p.ID())
	c.peersMu.Unlock()
	log.Info("BSC peer disconnected", "id", p.ID().TerminalString())
}

func (c *Client) PeerCount() int {
	c.peersMu.RLock()
	defer c.peersMu.RUnlock()
	return len(c.peers)
}

func (c *Client) Head() (uint64, common.Hash) {
	head, _ := c.chain.Head()
	return head.Number.Uint64(), head.Hash()
}

func (c *Client) StatsSnapshot() map[string]uint64 {
	return map[string]uint64{
		"blocks_in":      c.stats.BlocksIn.Load(),
		"blocks_new":     c.stats.BlocksNew.Load(),
		"blocks_invalid": c.stats.BlocksInvalid.Load(),
		"announces":      c.stats.Announces.Load(),
	}
}

func (c *Client) handleBlock(p *peer, b *types.Block, td *big.Int, recv time.Time) error {
	hash, number := b.Hash(), b.NumberU64()
	c.stats.BlocksIn.Add(1)
	if c.verify {
		if _, err := verifyHeader(b.Header(), c.network.Config.ChainID, time.Now()); err != nil {
			c.stats.BlocksInvalid.Add(1)
			return fmt.Errorf("invalid block %d %s: %w", number, hash.TerminalString(), err)
		}
		if err := verifyBody(b); err != nil {
			c.stats.BlocksInvalid.Add(1)
			return fmt.Errorf("invalid block %d %s: %w", number, hash.TerminalString(), err)
		}
	}
	first := c.seenBlocks.addNew(hash)
	if first {
		c.stats.BlocksNew.Add(1)
		if td != nil {
			c.chain.update(b.Header(), td)
		}
	}
	if c.onBlock != nil {
		c.onBlock(BlockEvent{
			Number: number, Hash: hash, Peer: p.ID(), PeerName: p.Fullname(), First: first,
			ReceivedAt: recv, BlockTime: time.UnixMilli(int64(b.Header().MilliTimestamp())), Block: b,
		})
	}
	return nil
}

type knownSet struct {
	mu  sync.Mutex
	set lru.BasicLRU[common.Hash, struct{}]
}

func newKnownSet(size int) *knownSet {
	return &knownSet{set: lru.NewBasicLRU[common.Hash, struct{}](size)}
}

func (k *knownSet) addNew(h common.Hash) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.set.Contains(h) {
		return false
	}
	k.set.Add(h, struct{}{})
	return true
}

type peer struct {
	*p2p.Peer
	rw p2p.MsgReadWriter
}
