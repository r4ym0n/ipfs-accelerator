package bsc

import (
	"fmt"
	"math/big"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
)

// Network bundles the static chain parameters needed to speak the eth protocol.
type Network struct {
	Name      string
	NetworkID uint64
	Config    *params.ChainConfig
	Genesis   *types.Block
}

// LookupNetwork returns the parameters of a well-known BSC network. The
// genesis headers are materialized here instead of importing core/genesis,
// which would otherwise pull the full BSC node dependency graph into the
// accelerator. genesisTest pins the resulting hashes.
func LookupNetwork(name string) (*Network, error) {
	switch name {
	case "mainnet", "bsc":
		return &Network{Name: name, NetworkID: 56, Config: params.BSCChainConfig,
			Genesis: genesisBlock(params.BSCChainConfig,
				"0x919fcc7ad870b53db0aa76eb588da06bacb6d230195100699fc928511003b422",
				"0x00000000000000000000000000000000000000000000000000000000000000002a7cdd959bfe8d9487b2a43b33565295a698f7e26488aa4d1955ee33403f8ccb1d4de5fb97c7ade29ef9f4360c606c7ab4db26b016007d3ad0ab86a0ee01c3b1283aa067c58eab4709f85e99d46de5fe685b1ded8013785d6623cc18d214320b6bb6475978f3adfc719c99674c072166708589033e2d9afec2be4ec20253b8642161bc3f444f53679c1f3d472f7be8361c80a4c1e7e9aaf001d0877f1cfde218ce2fd7544e0b2cc94692d4a704debef7bcb61328b8f7166496996a7da21cf1f1b04d9b3e26a3d0772d4c407bbe49438ed859fe965b140dcf1aab71a96bbad7cf34b5fa511d8e963dbba288b1960e75d64430b3230294d12c6ab2aac5c2cd68e80b16b581ea0a6e3c511bbd10f4519ece37dc24887e11b55d7ae2f5b9e386cd1b50a4550696d957cb4900f03a82012708dafc9e1b880fd083b32182b869be8e0922b81f8e175ffde54d797fe11eb03f9e3bf75f1d68bf0b8b6fb4e317a0f9d6f03eaf8ce6675bc60d8c4d90829ce8f72d0163c1d5cf348a862d55063035e7a025f4da968de7e4d7e4004197917f4070f1d6caa02bbebaebb5d7e581e4b66559e635f805ff0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000")}, nil
	case "chapel", "testnet":
		return &Network{Name: name, NetworkID: 97, Config: params.ChapelChainConfig,
			Genesis: genesisBlock(params.ChapelChainConfig,
				"0x62cbef2935ac1ada32fc9795d4b59e982febd8cd4a36d299066a877b225a9dde",
				"0x00000000000000000000000000000000000000000000000000000000000000001284214b9b9c85549ab3d2b972df0deef66ac2c9b71b214cb885500844365e95cd9942c7276e7fd8a2959d3f95eae5dc7d70144ce1b73b403b7eb6e0980a75ecd1309ea12fa2ed87a8744fbfc9b863d535552c16704d214347f29fa77f77da6d75d7c752f474cf03cceff28abc65c9cbae594f725c80e12d0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000")}, nil
	default:
		return nil, fmt.Errorf("unknown network %q", name)
	}
}

func genesisBlock(config *params.ChainConfig, stateRoot, extra string) *types.Block {
	_ = config // the config is carried by Network; the header alone determines the genesis hash
	return types.NewBlockWithHeader(&types.Header{
		Root:        common.HexToHash(stateRoot),
		TxHash:      types.EmptyTxsHash,
		ReceiptHash: types.EmptyReceiptsHash,
		Difficulty:  big.NewInt(1),
		Number:      big.NewInt(0),
		GasLimit:    40000000,
		Time:        1587390414,
		Coinbase:    common.HexToAddress("0xffffFFFfFFffffffffffffffFfFFFfffFFFfFFfE"),
		Extra:       hexutil.MustDecode(extra),
		UncleHash:   types.EmptyUncleHash,
	})
}

// chainView is the minimal chain state the consumer tracks: the best header it
// has seen and its total difficulty. It implements forkid.Blockchain.
type chainView struct {
	net *Network

	mu   sync.RWMutex
	head *types.Header
	td   *big.Int
}

var _ forkid.Blockchain = (*chainView)(nil)

func newChainView(net *Network) *chainView {
	return &chainView{
		net:  net,
		head: net.Genesis.Header(),
		td:   new(big.Int).Set(net.Genesis.Difficulty()),
	}
}

func (c *chainView) Config() *params.ChainConfig { return c.net.Config }
func (c *chainView) Genesis() *types.Block       { return c.net.Genesis }

func (c *chainView) CurrentHeader() *types.Header {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.head
}

func (c *chainView) Head() (*types.Header, *big.Int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.head, new(big.Int).Set(c.td)
}

// update advances the head if td is higher than the current one.
func (c *chainView) update(h *types.Header, td *big.Int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if td.Cmp(c.td) <= 0 {
		return false
	}
	c.head, c.td = h, new(big.Int).Set(td)
	return true
}

func (c *chainView) forkID() forkid.ID {
	h := c.CurrentHeader()
	return forkid.NewID(c.net.Config, c.net.Genesis, h.Number.Uint64(), h.Time)
}
