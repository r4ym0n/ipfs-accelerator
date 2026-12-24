package control

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
)

const (
	maxImageBytes = 5 * 1024 * 1024
	maxMetaBytes  = 1024 * 1024
	codecRaw      = 0x55
	codecDagPB    = 0x70
	mhSHA2256     = 0x12
)

// SplitIPFSRef extracts (CID, path) from ipfs:// references, gateway URLs and
// bare CIDs. Non-IPFS URLs return empty values.
func SplitIPFSRef(ref string) (string, string) {
	s := strings.TrimSpace(ref)
	if s == "" {
		return "", ""
	}
	if strings.HasPrefix(s, "ipfs://") {
		s = strings.TrimPrefix(s, "ipfs://")
	} else if i := strings.Index(s, "/ipfs/"); i >= 0 {
		s = s[i+len("/ipfs/"):]
	} else if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return "", ""
	}
	head, tail, hasPath := strings.Cut(s, "/")
	head = strings.TrimSpace(strings.SplitN(head, "?", 2)[0])
	if _, err := cid.Decode(head); err != nil {
		return "", ""
	}
	path := ""
	if hasPath {
		path = "/" + strings.SplitN(tail, "?", 2)[0]
	}
	return head, path
}

func CIDFromRef(ref string) string {
	c, _ := SplitIPFSRef(ref)
	return c
}

func decodeCID(text string) (cid.Cid, *mh.DecodedMultihash, bool) {
	c, err := cid.Decode(text)
	if err != nil {
		return cid.Undef, nil, false
	}
	decoded, err := mh.Decode(c.Hash())
	if err != nil {
		return cid.Undef, nil, false
	}
	return c, decoded, true
}

// CIDIdentityKey is the content identity key used by the metadata parse cache.
// CIDv0/CIDv1 aliases for the same codec share a key, while different codecs do not.
func CIDIdentityKey(text string) string {
	c, decoded, ok := decodeCID(text)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%d:%d:%s", c.Type(), decoded.Code, hex.EncodeToString(decoded.Digest))
}

func SupportedRoot(text string) bool {
	c, decoded, ok := decodeCID(text)
	if !ok || len(text) > 100 {
		return false
	}
	return (c.Type() == codecRaw || c.Type() == codecDagPB) && decoded.Code == mhSHA2256 && len(decoded.Digest) == 32
}

func ImageKey(ref string) string {
	c, path := SplitIPFSRef(ref)
	if c != "" && path != "" {
		sum := sha256.Sum256([]byte(c + path))
		return "path:" + hex.EncodeToString(sum[:])
	}
	if c != "" {
		return "cid:" + c
	}
	sum := sha256.Sum256([]byte(ref))
	return "url:" + hex.EncodeToString(sum[:])
}

func LooksLikeImage(body []byte, contentType string) bool {
	if len(body) == 0 || len(body) > maxImageBytes {
		return false
	}
	ct := strings.ToLower(strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0]))
	if strings.HasPrefix(ct, "image/") {
		return true
	}
	if bytes.HasPrefix(body, []byte("\xff\xd8\xff")) || bytes.HasPrefix(body, []byte("\x89PNG\r\n\x1a\n")) ||
		bytes.HasPrefix(body, []byte("GIF87a")) || bytes.HasPrefix(body, []byte("GIF89a")) {
		return true
	}
	if len(body) > 12 {
		ftyp := string(body[4:12])
		if ftyp == "ftypavif" || ftyp == "ftypheic" || ftyp == "ftypmif1" {
			return true
		}
	}
	if bytes.HasPrefix(body, []byte("RIFF")) && len(body) >= 12 && string(body[8:12]) == "WEBP" {
		return true
	}
	headLen := min(len(body), 256)
	head := bytes.ToLower(bytes.TrimSpace(body[:headLen]))
	return bytes.HasPrefix(head, []byte("<svg")) || bytes.HasPrefix(head, []byte("<?xml")) && bytes.Contains(head[:min(len(head), 200)], []byte("<svg"))
}
