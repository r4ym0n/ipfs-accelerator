package control

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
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

func verifyBlock(text string, data []byte) bool {
	_, decoded, ok := decodeCID(text)
	if !ok {
		return false
	}
	if decoded.Code == mhSHA2256 {
		sum := sha256.Sum256(data)
		return string(sum[:]) == string(decoded.Digest)
	}
	if decoded.Code == 0 {
		return string(data) == string(decoded.Digest)
	}
	return false
}

func validPathName(name string) bool {
	if name == "" || name == "." || name == ".." || len([]byte(name)) > 255 {
		return false
	}
	for _, r := range name {
		if r == '/' || r == '\\' || r == '%' || r < 32 || (r >= 127 && r <= 159) {
			return false
		}
	}
	return true
}

// ImagePathRef normalizes a bounded UnixFS file reference without using the
// host embedded in metadata as a fetch authority. It accepts ipfs://, gateway
// /ipfs/ URLs and bare CID/path forms, and returns ipfs://CID/escaped/path.
func ImagePathRef(ref string) string {
	if len(ref) == 0 || len(ref) > 4096 {
		return ""
	}
	u, err := url.Parse(strings.TrimSpace(ref))
	if err != nil || u.User != nil {
		return ""
	}
	escapedPath := u.EscapedPath()
	key := ""
	switch {
	case u.Scheme == "ipfs":
		key = u.Host + escapedPath
	case (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && strings.HasPrefix(escapedPath, "/ipfs/"):
		key = strings.TrimPrefix(escapedPath, "/ipfs/")
	case u.Scheme == "" && u.Host == "":
		key = strings.TrimPrefix(escapedPath, "/ipfs/")
	default:
		return ""
	}
	parts := strings.Split(key, "/")
	if len(parts) < 2 || len(parts) > 5 || len(parts[0]) > 100 {
		return ""
	}
	c, decoded, ok := decodeCID(parts[0])
	if !ok || c.Type() != codecDagPB || decoded.Code != mhSHA2256 || len(decoded.Digest) != 32 {
		return ""
	}
	clean := make([]string, 0, len(parts)-1)
	for _, encoded := range parts[1:] {
		name, err := url.PathUnescape(encoded)
		if err != nil || !validPathName(name) {
			return ""
		}
		clean = append(clean, url.PathEscape(name))
	}
	return "ipfs://" + parts[0] + "/" + strings.Join(clean, "/")
}

func SupportedImageRef(ref string) string {
	if normalized := ImagePathRef(ref); normalized != "" {
		return normalized
	}
	c, path := SplitIPFSRef(strings.SplitN(strings.SplitN(ref, "#", 2)[0], "?", 2)[0])
	if c == "" || path != "" || !SupportedRoot(c) {
		return ""
	}
	return "ipfs://" + c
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
