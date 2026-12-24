// Package calldata extracts metadata CIDs from transaction calldata and logs.
package calldata

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

var (
	cidTextRE = regexp.MustCompile(`(?:Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{20,100})`)
	xorProbe  = append([]byte{59}, []byte("bafkrei")...)

	// PortalAddress and Topic0 identify the confirmed Flap TokenCreated log.
	PortalAddress = common.HexToAddress("0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0")
	Topic0        = common.HexToHash("0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603")
)

// CIDFromText returns the first CID-looking string in s.
func CIDFromText(s string) string {
	return cidTextRE.FindString(s)
}

func printableEnough(b []byte) bool {
	if len(b) == 0 || !utf8.Valid(b) {
		return false
	}
	printable := 0
	for _, c := range b {
		if c == '\n' || c == '\r' || c == '\t' || (c >= 32 && c < 127) {
			printable++
		}
	}
	return printable*20 >= len(b)*19
}

func extractDirectCID(input []byte) string {
	if len(input) < 4 {
		return ""
	}
	body := input[4:]
	for pos := 0; pos+32 <= len(body); pos += 32 {
		size := int(binary.BigEndian.Uint32(body[pos+28 : pos+32]))
		if size < 10 || size > 4096 || pos+32+size > len(body) {
			continue
		}
		raw := body[pos+32 : pos+32+size]
		if printableEnough(raw) {
			if cid := CIDFromText(string(raw)); cid != "" {
				return cid
			}
		}
	}
	return ""
}

func decodeWrapperString(data, key []byte) []byte {
	out := append([]byte(nil), data...)
	for chunk := 8; chunk < len(out); chunk += 32 {
		size := min(20, len(out)-chunk)
		for i := 0; i < size; i++ {
			out[chunk+i] ^= key[i]
		}
	}
	return out
}

func base32CIDAt(raw []byte, pos int) string {
	if pos+59 > len(raw) || !bytes.HasPrefix(raw[pos:], []byte("baf")) {
		return ""
	}
	for _, c := range raw[pos : pos+59] {
		if !(c >= 'a' && c <= 'z' || c >= '2' && c <= '7') {
			return ""
		}
	}
	if pos+59 < len(raw) {
		c := raw[pos+59]
		if c >= 'a' && c <= 'z' || c >= '2' && c <= '7' {
			return ""
		}
	}
	return string(raw[pos : pos+59])
}

func extractRawCID(input []byte) string {
	for pos := 0; pos+59 <= len(input); pos++ {
		if input[pos] != 'b' {
			continue
		}
		if cid := base32CIDAt(input, pos); cid != "" {
			return cid
		}
	}
	return ""
}

func extractWrapperCID(input []byte, to *common.Address) string {
	if to == nil || len(input) < 4+60+7 {
		return ""
	}
	raw := input[4:]
	if !bytes.Contains(raw, xorProbe) {
		return ""
	}
	key := to.Bytes()
	for pos := 0; pos+60 <= len(raw); pos++ {
		if raw[pos] != 59 || pos+8 > len(raw) || !bytes.Equal(raw[pos+1:pos+8], []byte("bafkrei")) {
			continue
		}
		plainBytes := decodeWrapperString(raw[pos+1:pos+60], key)
		if !utf8.Valid(plainBytes) {
			continue
		}
		plain := string(plainBytes)
		if cid := CIDFromText(plain); cid == plain && len(cid) == 59 {
			return cid
		}
	}
	return ""
}

// ExtractCalldata extracts a metadata CID from a Flap creation transaction.
// It returns the CID and the extractor name. The result is transaction intent,
// not proof that TokenCreated executed.
func ExtractCalldata(tx *types.Transaction) (cid, extractor string) {
	data := tx.Data()
	if len(data) < 200 {
		return "", ""
	}
	if cid := extractDirectCID(data); cid != "" {
		return cid, "direct-abi"
	}
	if cid := extractWrapperCID(data, tx.To()); cid != "" {
		return cid, "xor-wrapper"
	}
	if tx.To() != nil {
		if cid := extractRawCID(data); cid != "" {
			return cid, "raw-cid"
		}
	}
	return "", ""
}

func abiWord(data []byte, i int) []byte {
	start := i * 32
	if start < 0 || start+32 > len(data) {
		return nil
	}
	return data[start : start+32]
}

func abiString(data []byte, i int) string {
	w := abiWord(data, i)
	if len(w) == 0 {
		return ""
	}
	off := int(binary.BigEndian.Uint32(w[28:]))
	if off <= 0 || off+32 > len(data) {
		return ""
	}
	n := int(binary.BigEndian.Uint32(data[off+28 : off+32]))
	if n <= 0 || n > 4096 || off+32+n > len(data) {
		return ""
	}
	return string(data[off+32 : off+32+n])
}

// MetadataFromLog extracts the metadata CID from a confirmed TokenCreated log.
func MetadataFromLog(l types.Log) string {
	if len(l.Topics) == 0 || l.Topics[0] != Topic0 || l.Address != PortalAddress {
		return ""
	}
	return CIDFromText(strings.TrimSpace(abiString(l.Data, 6)))
}

// SelectorHex returns the first four calldata bytes as a hex selector.
func SelectorHex(data []byte) string {
	if len(data) < 4 {
		return ""
	}
	return "0x" + hex.EncodeToString(data[:4])
}
