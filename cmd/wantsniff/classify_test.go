package main

import "testing"

// dagPbWrappedPumpJSON is the protobuf envelope shape seen live in R293:
// field1 Data(len) -> unixfs \x08\x02 file, \x12 len payload, trailing
// \x18 filesize. Strict json.Unmarshal rejects the trailing bytes; the
// classifier must still recognize the payload (0/148 v0 conversions before
// the fix).
func dagPbWrappedPumpJSON() []byte {
	payload := []byte(`{"name":"YARAOK","symbol":"YARAOK","image":"https://ipfs.io/ipfs/bafkreicotyjdvhaqdj5dvhwophik22w7adls2gkspih74ewuorjoylzlya","createdOn":"https://pump.fun"}`)
	inner := append([]byte{0x08, 0x02, 0x12}, encodeVarintForTest(uint64(len(payload)))...)
	inner = append(inner, payload...)
	inner = append(inner, 0x18)
	inner = append(inner, encodeVarintForTest(uint64(len(payload)))...)
	out := []byte{0x0a}
	out = append(out, encodeVarintForTest(uint64(len(inner)))...)
	return append(out, inner...)
}

func encodeVarintForTest(v uint64) []byte {
	var out []byte
	for v >= 0x80 {
		out = append(out, byte(v)|0x80)
		v >>= 7
	}
	return append(out, byte(v))
}

func TestClassifyDagPbWrappedPumpMetadata(t *testing.T) {
	if got := classifyBlockShape(dagPbWrappedPumpJSON()); got != "pump_metadata" {
		t.Fatalf("dag-pb wrapped pump metadata classified %q, want pump_metadata", got)
	}
}

func TestExtractImageCIDFromDagPbWrapped(t *testing.T) {
	got := extractImageCID(dagPbWrappedPumpJSON())
	want := "bafkreicotyjdvhaqdj5dvhwophik22w7adls2gkspih74ewuorjoylzlya"
	if got != want {
		t.Fatalf("extractImageCID = %q, want %q", got, want)
	}
}

func TestClassifyRawLeafPumpMetadata(t *testing.T) {
	raw := []byte(`{"name":"X","symbol":"X","image":"ipfs://bafkreicotyjdvhaqdj5dvhwophik22w7adls2gkspih74ewuorjoylzlya"}`)
	if got := classifyBlockShape(raw); got != "pump_metadata" {
		t.Fatalf("raw leaf classified %q, want pump_metadata", got)
	}
}

func TestImageWithEmbeddedJSONCommentStaysImage(t *testing.T) {
	// small png carrying a json text chunk: magic must win over the json scan
	png := append([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a},
		[]byte(`{"comment":"json inside image"}`)...)
	if got := classifyBlockShape(png); got != "image" {
		t.Fatalf("png with embedded json classified %q, want image", got)
	}
}
