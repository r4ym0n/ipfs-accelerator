package bsc

import (
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/rlp"
)

func TestWireRequestPacketShapes(t *testing.T) {
	origin := &getBlockHeadersRequest{Origin: hashOrNumber{Number: 42}, Amount: 2, Skip: 1, Reverse: true}
	raw, err := rlp.EncodeToBytes([]any{uint64(7), origin})
	if err != nil {
		t.Fatal(err)
	}
	var headers getBlockHeadersPacket
	if err := rlp.DecodeBytes(raw, &headers); err != nil {
		t.Fatal(err)
	}
	if headers.RequestId != 7 || headers.Request == nil || headers.Request.Origin.Number != 42 || !headers.Request.Reverse {
		t.Fatalf("bad headers packet %+v", headers)
	}

	hash := common.HexToHash("0x1234")
	for _, tc := range []struct {
		name string
		out  any
		in   any
	}{
		{"bodies", &getBlockBodiesPacket{RequestId: 8, Hashes: []common.Hash{hash}}, new(getBlockBodiesPacket)},
		{"receipts", &getReceiptsPacket{RequestId: 9, Hashes: []common.Hash{hash}}, new(getReceiptsPacket)},
		{"pooled", &getPooledTransactionsPacket{RequestId: 10, Hashes: []common.Hash{hash}}, new(getPooledTransactionsPacket)},
	} {
		raw, err := rlp.EncodeToBytes(tc.out)
		if err != nil {
			t.Fatal(err)
		}
		if err := rlp.DecodeBytes(raw, tc.in); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
}

func TestUpgradeStatusExtensionShape(t *testing.T) {
	raw, err := (&upgradeStatusExtension{DisablePeerTxBroadcast: true}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	var decoded upgradeStatusExtension
	if err := rlp.DecodeBytes(*raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.DisablePeerTxBroadcast {
		t.Fatal("extension did not round trip")
	}
}
