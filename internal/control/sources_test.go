package control

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/mr-tron/base58"
)

func zpadHex(n uint64) string { return fmt.Sprintf("%064x", n) }

func encABIString(s string) string {
	raw := []byte(s)
	pad := (32 - len(raw)%32) % 32
	return zpadHex(uint64(len(raw))) + fmt.Sprintf("%x", raw) + strings.Repeat("00", pad)
}

func flapTestData(token string) string {
	chunks := []string{encABIString("Name"), encABIString("SYM"), encABIString("ipfs://" + testMetaCID)}
	offsets := []uint64{}
	pos := uint64(7 * 32)
	for _, chunk := range chunks {
		offsets = append(offsets, pos)
		pos += uint64(len(chunk) / 2)
	}
	words := []string{
		zpadHex(1770000000), zpadHex(0), zpadHex(1),
		strings.Repeat("0", 24) + strings.TrimPrefix(token, "0x"),
		zpadHex(offsets[0]), zpadHex(offsets[1]), zpadHex(offsets[2]),
	}
	return "0x" + strings.Join(words, "") + strings.Join(chunks, "")
}

func TestFlapLogCandidateDecode(t *testing.T) {
	token := "0x000000000000000000000000000000000000abcd"
	ev := map[string]any{
		"address": FlapPortal, "topics": []any{FlapTopic0},
		"transactionHash": "0xabc", "logIndex": "0x2", "data": flapTestData(token),
	}
	cand := FlapLogCandidate(ev)
	if cand == nil {
		t.Fatal("missing candidate")
	}
	if cand.Chain != "bsc" || strings.ToLower(cand.Token) != token || cand.Symbol != "SYM" ||
		cand.MetadataRef != "ipfs://"+testMetaCID || cand.EventKey != "0xabc:0x2" ||
		cand.UpstreamGateway != FlapGateway {
		t.Fatalf("candidate=%+v", cand)
	}
	bad := map[string]any{}
	for key, value := range ev {
		bad[key] = value
	}
	bad["removed"] = true
	if FlapLogCandidate(bad) != nil {
		t.Fatal("removed log accepted")
	}
	delete(bad, "removed")
	bad["address"] = token
	if FlapLogCandidate(bad) != nil {
		t.Fatal("wrong address accepted")
	}
}

func TestPumpPortalEventProductionParsing(t *testing.T) {
	event := map[string]any{
		"txType": "create", "mint": "11111111111111111111111111111111",
		"uri": "ipfs://" + testMetaCID + "?x=1", "image": "ipfs://" + testImageCID,
		"signature": "sig",
	}
	mint, meta, image, key, ok := ParsePumpPortalEvent(event)
	if !ok || mint != "11111111111111111111111111111111" || meta != testMetaCID ||
		image != "ipfs://"+testImageCID || key != "sig" {
		t.Fatalf("mint=%q meta=%q image=%q key=%q ok=%v", mint, meta, image, key, ok)
	}
	nested := map[string]any{"type": "new-token", "data": map[string]any{
		"mint": "11111111111111111111111111111111", "uri": "ipfs://" + testMetaCID,
	}}
	if _, meta, _, _, ok = ParsePumpPortalEvent(nested); !ok || meta != testMetaCID {
		t.Fatalf("nested new-token rejected meta=%q ok=%v", meta, ok)
	}
	event["uri"] = "https://example.com/metadata.json"
	_, meta, _, _, ok = ParsePumpPortalEvent(event)
	if !ok || meta != "" {
		t.Fatalf("non-IPFS metadata binding accepted meta=%q ok=%v", meta, ok)
	}
	event["txType"] = "sell"
	if _, _, _, _, ok = ParsePumpPortalEvent(event); ok {
		t.Fatal("non-create accepted")
	}
}

func TestPumpCreateEventsFromLogs(t *testing.T) {
	mintRaw := make([]byte, 32)
	for i := range mintRaw {
		mintRaw[i] = byte(i)
	}
	uri := "https://example.test/metadata.json"
	field := func(s string) []byte {
		raw := []byte(s)
		out := make([]byte, 4, 4+len(raw))
		binary.LittleEndian.PutUint32(out, uint32(len(raw)))
		return append(out, raw...)
	}
	payload := append([]byte(nil), pumpCreateDisc[:8]...)
	payload = append(payload, field("Name")...)
	payload = append(payload, field("SYM")...)
	payload = append(payload, field(uri)...)
	payload = append(payload, mintRaw...)
	mint, decoded, ok := decodePumpCreateEvent(payload)
	if !ok || mint != base58.Encode(mintRaw) || decoded != uri {
		t.Fatalf("mint=%q uri=%q ok=%v", mint, decoded, ok)
	}
	encoded := base64.StdEncoding.EncodeToString(payload)
	inside := PumpCreateEventsFromLogs([]string{
		"Program " + PumpProgram + " invoke [1]",
		"Program data: " + encoded,
		"Program " + PumpProgram + " success",
	})
	if len(inside) != 1 || inside[0][0] != mint || inside[0][1] != uri {
		t.Fatalf("inside=%v", inside)
	}
	if outside := PumpCreateEventsFromLogs([]string{"Program data: " + encoded}); len(outside) != 0 {
		t.Fatalf("outside=%v", outside)
	}
}

func TestShrineCandidate(t *testing.T) {
	ev := map[string]any{
		"type": "new_launch", "protocol": "FLAP", "token": "0xE1537D755e24f4f8C5e055ED26Cd4593a4E1bF88",
		"symbol": "SBAK", "txHash": "0xf818", "timestamp": float64(1796972618), "meta": testMetaCID,
	}
	cand := ShrineCandidate(ev, "bsc", "shrine-bnb", false)
	if cand == nil || cand.Chain != "bsc" || cand.Token != strings.ToLower(ev["token"].(string)) ||
		cand.MetadataRef != testMetaCID || cand.UpstreamGateway != FlapGateway || cand.EventTS != 1796972618 {
		t.Fatalf("candidate=%+v", cand)
	}
	ev["meta"] = "https://example.com/m.json"
	if ShrineCandidate(ev, "bsc", "shrine-bnb", false) != nil {
		t.Fatal("non-IPFS metadata accepted")
	}
	ev["image"] = "ipfs://" + testImageCID
	if hint := ShrineCandidate(ev, "bsc", "shrine-bnb", true); hint == nil || hint.ImageRef == "" {
		t.Fatalf("image-only hint missing: %+v", hint)
	}
	ev["type"] = "graduated"
	if ShrineCandidate(ev, "bsc", "shrine-bnb", true) != nil {
		t.Fatal("graduated event accepted")
	}
}

func TestFourMemeRowsAndStaticPath(t *testing.T) {
	rows := FourMemeRows(map[string]any{"data": map[string]any{"list": []any{
		map[string]any{"address": "0xabc", "imgUrl": "/a/b.png"},
		map[string]any{"tokenAddress": "0xdef", "image": "https://static.four.meme/x.png"},
	}}})
	if len(rows) != 2 || rows[0].ImageRef != FourMemeCDN+"a/b.png" {
		t.Fatalf("rows=%+v", rows)
	}
	if FourMemeStaticPath(FourMemeCDN+"a/b.png") != "/a/b.png" {
		t.Fatal("static path rejected")
	}
	if FourMemeStaticPath(FourMemeCDN+"../secret.png") != "" {
		t.Fatal("traversal accepted")
	}
	if !ValidEVMAddress("0x000000000000000000000000000000000000abcd") ||
		ValidEVMAddress("0x0000000000000000000000000000000000000000") {
		t.Fatal("bad EVM address validation")
	}
}

func TestParsePumpPortalEventAcceptsMissingTxTypeLikeField(t *testing.T) {
	event := map[string]any{"mint": "11111111111111111111111111111111", "uri": "ipfs://" + testMetaCID}
	_, meta, _, _, ok := ParsePumpPortalEvent(event)
	if !ok || meta != testMetaCID {
		t.Fatalf("missing txType rejected meta=%q ok=%v", meta, ok)
	}
}
