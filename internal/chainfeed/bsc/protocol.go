package bsc

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/rlp"
)

const (
	ethVersion       = ethVersionWire
	handshakeTimeout = 5 * time.Second
	maxMessageSize   = 10 * 1024 * 1024
)

var (
	errExtraStatus   = errors.New("extra status message")
	errMsgTooLarge   = errors.New("message too large")
	errNetworkID     = errors.New("network id mismatch")
	errGenesis       = errors.New("genesis mismatch")
	errProtoVersion  = errors.New("protocol version mismatch")
	errInvalidTD     = errors.New("invalid total difficulty")
	errUnexpectedMsg = errors.New("unexpected message")
)

type enrEntry struct {
	ForkID forkid.ID
	Rest   []rlp.RawValue `rlp:"tail"`
}

func (enrEntry) ENRKey() string { return "eth" }

type blockHeadersPacket struct {
	RequestId uint64
	Headers   []*types.Header
}

type blockBody struct {
	Transactions []*types.Transaction
	Uncles       []*types.Header
	Withdrawals  []*types.Withdrawal `rlp:"optional"`
	Sidecars     types.BlobSidecars  `rlp:"optional"`
}

type blockBodiesPacket struct {
	RequestId uint64
	Bodies    []blockBody
}

type pooledTxsPacket struct {
	RequestId uint64
	Txs       []*types.Transaction
}

type receiptsPacket struct {
	RequestId uint64
	Receipts  []rlp.RawValue
}

// handshake runs the eth/68 status exchange followed by BSC's UpgradeStatus.
func (c *Client) handshake(p *peer) error {
	head, td := c.chain.Head()
	status := &statusPacket68{
		ProtocolVersion: ethVersion,
		NetworkID:       c.network.NetworkID,
		TD:              td,
		Head:            head.Hash(),
		Genesis:         c.network.Genesis.Hash(),
		ForkID:          c.chain.forkID(),
	}
	var remote statusPacket68
	if err := exchange(
		func() error { return p2p.Send(p.rw, statusMsg, status) },
		func() error { return c.readStatus(p, &remote) },
	); err != nil {
		return err
	}

	// The consumer only wants blocks. Ask the remote side not to spend bandwidth
	// broadcasting mempool transactions to us.
	ext, err := (&upgradeStatusExtension{DisablePeerTxBroadcast: true}).Encode()
	if err != nil {
		return err
	}
	var upgrade upgradeStatusPacket
	return exchange(
		func() error { return p2p.Send(p.rw, upgradeStatusMsg, &upgradeStatusPacket{Extension: ext}) },
		func() error { return readMsg(p.rw, upgradeStatusMsg, &upgrade) },
	)
}

func (c *Client) readStatus(p *peer, status *statusPacket68) error {
	if err := readMsg(p.rw, statusMsg, status); err != nil {
		return err
	}
	if status.NetworkID != c.network.NetworkID {
		return fmt.Errorf("%w: %d", errNetworkID, status.NetworkID)
	}
	if status.ProtocolVersion != ethVersion {
		return fmt.Errorf("%w: %d", errProtoVersion, status.ProtocolVersion)
	}
	if status.Genesis != c.network.Genesis.Hash() {
		return fmt.Errorf("%w: %x", errGenesis, status.Genesis)
	}
	if err := c.forkFilter(status.ForkID); err != nil {
		return fmt.Errorf("fork id rejected: %v", err)
	}
	if !validTD(status.TD) {
		return errInvalidTD
	}
	return nil
}

func readMsg(rw p2p.MsgReader, code uint64, val interface{}) error {
	msg, err := rw.ReadMsg()
	if err != nil {
		return err
	}
	defer msg.Discard()
	if msg.Code != code {
		return fmt.Errorf("%w: got %#x, want %#x", errUnexpectedMsg, msg.Code, code)
	}
	if msg.Size > maxMessageSize {
		return errMsgTooLarge
	}
	return msg.Decode(val)
}

func exchange(send, recv func() error) error {
	errc := make(chan error, 2)
	go func() { errc <- send() }()
	go func() { errc <- recv() }()
	timeout := time.NewTimer(handshakeTimeout)
	defer timeout.Stop()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errc:
			if err != nil {
				return err
			}
		case <-timeout.C:
			return p2p.DiscReadTimeout
		}
	}
	return nil
}

func validTD(td *big.Int) bool {
	return td != nil && td.Sign() > 0 && td.BitLen() <= 100
}

func (c *Client) handleMsg(p *peer) error {
	msg, err := p.rw.ReadMsg()
	if err != nil {
		return err
	}
	defer msg.Discard()
	if msg.Size > maxMessageSize {
		return errMsgTooLarge
	}
	switch msg.Code {
	case statusMsg, upgradeStatusMsg:
		return errExtraStatus

	case newBlockMsg:
		var ann newBlockPacket
		if err := msg.Decode(&ann); err != nil {
			return fmt.Errorf("decode NewBlock: %w", err)
		}
		if ann.Block == nil || !validTD(ann.TD) {
			return fmt.Errorf("invalid NewBlock packet")
		}
		block := ann.Block
		if len(ann.Sidecars) > 0 {
			block = block.WithSidecars(ann.Sidecars)
		}
		return c.handleBlock(p, block, ann.TD, msg.ReceivedAt)

	case newBlockHashesMsg:
		var ann newBlockHashesPacket
		if err := msg.Decode(&ann); err != nil {
			return fmt.Errorf("decode NewBlockHashes: %w", err)
		}
		c.stats.Announces.Add(uint64(len(ann)))
		return nil

	case getBlockHeadersMsg:
		var req getBlockHeadersPacket
		if err := msg.Decode(&req); err != nil {
			return fmt.Errorf("decode GetBlockHeaders: %w", err)
		}
		return p2p.Send(p.rw, blockHeadersMsg, &blockHeadersPacket{RequestId: req.RequestId})

	case getBlockBodiesMsg:
		var req getBlockBodiesPacket
		if err := msg.Decode(&req); err != nil {
			return fmt.Errorf("decode GetBlockBodies: %w", err)
		}
		return p2p.Send(p.rw, blockBodiesMsg, &blockBodiesPacket{RequestId: req.RequestId})

	case getReceiptsMsg:
		var req getReceiptsPacket
		if err := msg.Decode(&req); err != nil {
			return fmt.Errorf("decode GetReceipts: %w", err)
		}
		return p2p.Send(p.rw, receiptsMsg, &receiptsPacket{RequestId: req.RequestId})

	case getPooledTransactionsMsg:
		var req getPooledTransactionsPacket
		if err := msg.Decode(&req); err != nil {
			return fmt.Errorf("decode GetPooledTransactions: %w", err)
		}
		return p2p.Send(p.rw, pooledTransactionsMsg, &pooledTxsPacket{RequestId: req.RequestId})

	default:
		// Transactions and pooled-transaction announcements are intentionally not
		// decoded in the block-only consumer; msg.Discard drains them.
		return nil
	}
}
