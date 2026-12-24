package chainfeed

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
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

func TestScannerEmitsNormalizedSignalOnce(t *testing.T) {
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
	signals := scanner.ScanBlock(ev)
	if len(signals) != 1 {
		t.Fatalf("got %d signals", len(signals))
	}
	h := signals[0]
	if h.Chain != "bsc" || h.Platform != "flap" || h.Kind != platforms.KindMetadata || h.Trust != TrustSpeculative || h.Source != SourceNewBlock || h.UpstreamGateway == "" || h.SeenMS == 0 {
		t.Fatalf("bad signal %+v", h)
	}
	if h.CID == "" || h.MetadataRef != h.CID || h.TxHash != tx.Hash().Hex() || h.Key != tx.Hash().Hex() || h.EventKey != tx.Hash().Hex() || h.BlockNumber != 1 {
		t.Fatalf("bad binding fields %+v", h)
	}
	if again := scanner.ScanBlock(ev); len(again) != 0 {
		t.Fatalf("duplicate signal %+v", again)
	}
	stats := scanner.Stats()
	if stats.Signals != 1 || stats.DuplicateTx != 1 || stats.PlatformHits["flap"] != 1 {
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
	if signals := scanner.ScanBlock(ev); len(signals) != 0 {
		t.Fatalf("unexpected signals %+v", signals)
	}
	if stats := scanner.Stats(); stats.Filtered != 1 || stats.Signals != 0 {
		t.Fatalf("bad stats %+v", stats)
	}
}

func TestSignalJSONUsesUnifiedContract(t *testing.T) {
	selectors := map[string]bool{"0x101e8952": true}
	decoders, err := platforms.Enabled("flap", selectors)
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewScanner(decoders)
	now := time.Now()
	ev := BlockInput{
		Number: 1, Hash: common.HexToHash("0xabc"), First: true,
		ReceivedAt: now, BlockTime: now.Add(-100 * time.Millisecond), Transactions: testBlock(rawFlapTx()).Transactions(),
	}
	signals := scanner.ScanBlock(ev)
	if len(signals) != 1 {
		t.Fatalf("got %d signals", len(signals))
	}
	data, err := json.Marshal(signals[0])
	if err != nil {
		t.Fatal(err)
	}
	var row map[string]interface{}
	if err := json.Unmarshal(data, &row); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"source", "chain", "key", "event_key", "seen_ms", "kind", "trust", "cid", "metadata_ref", "upstream_gateway", "observed_at"} {
		if _, ok := row[key]; !ok {
			t.Fatalf("missing %s in %s", key, data)
		}
	}
	if _, ok := row["metadata_cid"]; ok {
		t.Fatalf("legacy metadata_cid present in %s", data)
	}
}
