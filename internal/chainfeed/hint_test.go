package chainfeed

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"ipfs-accelerator/internal/chainfeed/platforms"
)

func rawFlapTx() *types.Transaction {
	cid := "bafkreigakdcm6q3x3dvrk5nvkpjyjujjz7o2u7pjjqkmbclcgh4hvitguu"
	selector, _ := hex.DecodeString("101e8952")
	data := append(selector, bytes.Repeat([]byte{0}, 150)...)
	data = append(data, []byte(cid)...)
	return types.NewTransaction(0, common.HexToAddress("0x1"), big.NewInt(0), 100000, big.NewInt(1), data)
}

func testBlock(txs ...*types.Transaction) *types.Block {
	return types.NewBlockWithHeader(&types.Header{
		Number: big.NewInt(1), Time: uint64(time.Now().Unix()), Difficulty: big.NewInt(2),
	}).WithBody(types.Body{Transactions: txs})
}

func TestScannerEmitsNormalizedHintOnce(t *testing.T) {
	selectors := map[string]bool{"0x101e8952": true}
	decoders, err := platforms.Enabled("flap", selectors)
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(decoders)
	tx := rawFlapTx()
	ev := BlockInput{
		Number: 1, Hash: common.HexToHash("0xabc"), First: true,
		ReceivedAt: time.Now(), BlockTime: time.Now().Add(-100 * time.Millisecond), Transactions: testBlock(tx).Transactions(),
	}
	hints := scanner.ScanBlock(ev)
	if len(hints) != 1 {
		t.Fatalf("got %d hints", len(hints))
	}
	h := hints[0]
	if h.Chain != "bsc" || h.Platform != "flap" || h.Kind != platforms.KindMetadataCID || !h.Speculative {
		t.Fatalf("bad hint %+v", h)
	}
	if h.CID == "" || h.TxHash != tx.Hash().Hex() || h.BlockNumber != 1 {
		t.Fatalf("bad binding fields %+v", h)
	}
	if again := scanner.ScanBlock(ev); len(again) != 0 {
		t.Fatalf("duplicate emitted %+v", again)
	}
	stats := scanner.Stats()
	if stats.Hints != 1 || stats.DuplicateTx != 1 || stats.PlatformHits["flap"] != 1 {
		t.Fatalf("bad stats %+v", stats)
	}
}

func TestScannerDropsFilteredSelector(t *testing.T) {
	decoders, err := platforms.Enabled("flap", map[string]bool{"0x8cb5772c": true})
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(decoders)
	ev := BlockInput{Number: 1, First: true, ReceivedAt: time.Now(), BlockTime: time.Now(), Transactions: testBlock(rawFlapTx()).Transactions()}
	if hints := scanner.ScanBlock(ev); len(hints) != 0 {
		t.Fatalf("unexpected hints %+v", hints)
	}
	if stats := scanner.Stats(); stats.Filtered != 1 || stats.Hints != 0 {
		t.Fatalf("bad stats %+v", stats)
	}
}
