package bsc

import (
	"fmt"
	"io"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rlp"
)

// This file contains the small eth/68 wire subset consumed by blockfeed. It is
// copied shape-for-shape from BSC's eth protocol definitions, without importing
// the full node protocol handler package and its execution/txpool dependencies.
const (
	ethVersionWire = 68
	ethLengthWire  = 17

	statusMsg                     = 0x00
	newBlockHashesMsg             = 0x01
	transactionsMsg               = 0x02
	getBlockHeadersMsg            = 0x03
	blockHeadersMsg               = 0x04
	getBlockBodiesMsg             = 0x05
	blockBodiesMsg                = 0x06
	newBlockMsg                   = 0x07
	newPooledTransactionHashesMsg = 0x08
	getPooledTransactionsMsg      = 0x09
	pooledTransactionsMsg         = 0x0a
	upgradeStatusMsg              = 0x0b
	getReceiptsMsg                = 0x0f
	receiptsMsg                   = 0x10
)

type statusPacket68 struct {
	ProtocolVersion uint32
	NetworkID       uint64
	TD              *big.Int
	Head            common.Hash
	Genesis         common.Hash
	ForkID          forkid.ID
}

type upgradeStatusExtension struct {
	DisablePeerTxBroadcast bool
}

func (e *upgradeStatusExtension) Encode() (*rlp.RawValue, error) {
	rawBytes, err := rlp.EncodeToBytes(e)
	if err != nil {
		return nil, err
	}
	raw := rlp.RawValue(rawBytes)
	return &raw, nil
}

type upgradeStatusPacket struct {
	Extension *rlp.RawValue `rlp:"nil"`
}

type newBlockPacket struct {
	Block    *types.Block
	TD       *big.Int
	Sidecars types.BlobSidecars `rlp:"optional"`
}

type newBlockHashesPacket []struct {
	Hash   common.Hash
	Number uint64
}

type hashOrNumber struct {
	Hash   common.Hash
	Number uint64
}

func (hn *hashOrNumber) EncodeRLP(w io.Writer) error {
	if hn.Hash == (common.Hash{}) {
		return rlp.Encode(w, hn.Number)
	}
	if hn.Number != 0 {
		return fmt.Errorf("both origin hash (%x) and number (%d) provided", hn.Hash, hn.Number)
	}
	return rlp.Encode(w, hn.Hash)
}

func (hn *hashOrNumber) DecodeRLP(s *rlp.Stream) error {
	_, size, err := s.Kind()
	switch {
	case err != nil:
		return err
	case size == 32:
		hn.Number = 0
		return s.Decode(&hn.Hash)
	case size <= 8:
		hn.Hash = common.Hash{}
		return s.Decode(&hn.Number)
	default:
		return fmt.Errorf("invalid input size %d for origin", size)
	}
}

type getBlockHeadersRequest struct {
	Origin  hashOrNumber
	Amount  uint64
	Skip    uint64
	Reverse bool
}

type getBlockHeadersPacket struct {
	RequestId uint64
	Request   *getBlockHeadersRequest
}

type getBlockBodiesPacket struct {
	RequestId uint64
	Hashes    []common.Hash
}

type getReceiptsPacket struct {
	RequestId uint64
	Hashes    []common.Hash
}

type getPooledTransactionsPacket struct {
	RequestId uint64
	Hashes    []common.Hash
}
