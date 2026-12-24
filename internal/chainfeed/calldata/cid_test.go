package calldata

import (
	"bytes"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func TestWrapperCID(t *testing.T) {
	cid := []byte("bafkreigakdcm6q3x3dvrk5nvkpjyjujjz7o2u7pjjqkmbclcgh4hvitguu")
	to := common.HexToAddress("0x1111111111111111111111111111111111111111")
	enc := decodeWrapperString(cid, to.Bytes())
	input := append([]byte{0xf7, 0x52, 0xef, 0x6c}, bytes.Repeat([]byte{0}, 32)...)
	input = append(input, 59)
	input = append(input, enc...)
	if got := extractWrapperCID(input, &to); got != string(cid) {
		t.Fatalf("got %q want %q", got, cid)
	}
}

func TestCIDFromText(t *testing.T) {
	cid := "bafkreigakdcm6q3x3dvrk5nvkpjyjujjz7o2u7pjjqkmbclcgh4hvitguu"
	if got := CIDFromText("ipfs://" + cid); got != cid {
		t.Fatalf("got %q", got)
	}
}

func TestRawCIDAtUnalignedOffset(t *testing.T) {
	cid := "bafkreihxtwjhav43mmrubzcx7dtkjeofqzzdyguu6ywm6qy6vn2dmpslza"
	input := append([]byte{0x10, 0x1e, 0x89, 0x52}, bytes.Repeat([]byte{0}, 1059)...)
	input = append(input, 59)
	input = append(input, []byte(cid)...)
	input = append(input, 0)
	if got := extractRawCID(input); got != cid {
		t.Fatalf("got %q want %q", got, cid)
	}
}

func TestRawCIDBoundary(t *testing.T) {
	cid := "bafkreihxtwjhav43mmrubzcx7dtkjeofqzzdyguu6ywm6qy6vn2dmpslza"
	if got := extractRawCID([]byte(cid + "a")); got != "" {
		t.Fatalf("overlong CID accepted: %q", got)
	}
	if got := extractRawCID([]byte("xx" + cid + "-")); got != cid {
		t.Fatalf("got %q want %q", got, cid)
	}
}
