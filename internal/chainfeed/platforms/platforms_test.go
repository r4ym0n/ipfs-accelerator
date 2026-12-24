package platforms

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

func word(v int64) []byte {
	out := make([]byte, 32)
	new(big.Int).SetInt64(v).FillBytes(out)
	return out
}

func encodeBytes(payload []byte) []byte {
	out := append(word(int64(len(payload))), payload...)
	if rem := len(payload) % 32; rem != 0 {
		out = append(out, bytes.Repeat([]byte{0}, 32-rem)...)
	}
	return out
}

func createTokenInput(requestID int64) []byte {
	inner := append(word(32), word(requestID)...)
	inner = append(inner, bytes.Repeat([]byte{0}, 96)...)
	args := append(word(64), word(256)...)
	args = append(args, encodeBytes(inner)...)
	args = append(args, encodeBytes([]byte{1, 2, 3})...)
	selector, _ := hex.DecodeString(strings.TrimPrefix(FourMemeCreateTokenSelector, "0x"))
	return append(selector, args...)
}

func TestCreateTokenRequestID(t *testing.T) {
	got, ok := CreateTokenRequestID(createTokenInput(103488194))
	if !ok || got.Int64() != 103488194 {
		t.Fatalf("got %v ok %v", got, ok)
	}
}

func TestCreateTokenRequestIDMainnetLayout(t *testing.T) {
	// Transaction 0xb409c3b36e58564d8ae70a0a485cdee902efcbeff37628be37724df259858085.
	input, err := hex.DecodeString("519ebb100000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000000000030000000000000000000000000000000000000000000000000000000000000002a0000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000062b1ac2f6310da41d93a6fa7a28edc1f041ae4a1bb541b234c9003d3c30e22abba2beb7000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000002400000000000000000000000000000000000000000033b2e3c9fd0803ce800000000000000000000000000000000000000000000000295be96e64066972000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000ad3c9a8d9900e39f3f2b3aeabbd1a5cd30fd1e750001400002df030200002400000000000000000000000000000000000000000000000000f175aa50ef0580000000000000000000000000000000000000000000000000000000018d1daea000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000006b2cced900000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000006e6a091e6879200000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000006e6a091e6879200000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000041890ad028cdcd36d1239dd65840d4977bdc7e4ecd8beb608a4f1ab50fe1c422ae4dbe7cb3352517f4f1ce740b27648ba7248998e13dd25c9c18ca5c223e5d53621c00000000000000000000000000000000000000000000000000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	got, ok := CreateTokenRequestID(input)
	if !ok || got.Int64() != 103488194 {
		t.Fatalf("got %v ok %v", got, ok)
	}
}

func TestCreateTokenRequestIDRejectsBadInput(t *testing.T) {
	for _, input := range [][]byte{nil, {1, 2, 3}, createTokenInput(1)[:80]} {
		if got, ok := CreateTokenRequestID(input); ok || got != nil {
			t.Fatalf("unexpected decode %v ok %v", got, ok)
		}
	}
}

func TestFourMemeDecoderRequiresManager(t *testing.T) {
	tx := types.NewTransaction(0, FourMemeTokenManager2, big.NewInt(0), 100000, big.NewInt(1), createTokenInput(42))
	hit, ok := (FourMeme{}).Decode(tx)
	if !ok || hit.RequestID != "42" || hit.Kind != KindRequestID {
		t.Fatalf("unexpected hit %+v ok %v", hit, ok)
	}
	other := types.NewTransaction(0, common.HexToAddress("0x1"), big.NewInt(0), 100000, big.NewInt(1), createTokenInput(42))
	if hit, ok := (FourMeme{}).Decode(other); ok {
		t.Fatalf("unexpected foreign hit %+v", hit)
	}
}

func TestGraFunDecoderPlaintextCID(t *testing.T) {
	cid := "bafkreigakdcm6q3x3dvrk5nvkpjyjujjz7o2u7pjjqkmbclcgh4hvitguu"
	data := append([]byte{0x12, 0x34, 0x56, 0x78}, bytes.Repeat([]byte{0}, 150)...)
	data = append(data, []byte(cid)...)
	tx := types.NewTransaction(0, GraFunTokenSale, big.NewInt(0), 100000, big.NewInt(1), data)
	hit, ok := (GraFun{}).Decode(tx)
	if !ok || hit.CID != cid || hit.Kind != KindMetadataCID {
		t.Fatalf("unexpected hit %+v ok %v", hit, ok)
	}
}

func TestEnabledDefaults(t *testing.T) {
	decoders, err := Enabled("", map[string]bool{"0x1": true})
	if err != nil || len(decoders) != 3 {
		t.Fatalf("got %v err %v", Names(decoders), err)
	}
}
