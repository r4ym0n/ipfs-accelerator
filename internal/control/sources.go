package control

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mr-tron/base58"
)

const (
	FlapPortal  = "0xe2cE6ab80874Fa9Fa2aAE65D277Dd6B8e65C9De0"
	FlapTopic0  = "0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603"
	FlapGateway = "https://flap.mypinata.cloud"
	PumpGateway = "https://pump.mypinata.cloud"
	PumpProgram = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
	FourMemeCDN = "https://static.four.meme/"
	maxEventRef = 4096
)

var (
	solanaMintRE   = regexp.MustCompile(`^[1-9A-HJ-NP-Za-km-z]{32,44}$`)
	evmAddressRE   = regexp.MustCompile(`^0x[0-9a-fA-F]{40}$`)
	staticPathRE   = regexp.MustCompile(`^[a-zA-Z0-9_./-]{1,512}$`)
	pumpCreateDisc = sha256.Sum256([]byte("event:CreateEvent"))
)

func jsonString(row map[string]any, keys ...string) string {
	for _, key := range keys {
		if value, ok := row[key].(string); ok {
			return value
		}
	}
	return ""
}

func jsonInt(row map[string]any, key string) int64 {
	switch value := row[key].(type) {
	case float64:
		return int64(value)
	case int64:
		return value
	case int:
		return int64(value)
	case string:
		n, _ := strconv.ParseInt(value, 10, 64)
		return n
	default:
		return 0
	}
}

func abiWord(data string, i int) string {
	d := strings.TrimPrefix(data, "0x")
	start := i * 64
	if i < 0 || len(d) < start+64 {
		return ""
	}
	return d[start : start+64]
}

func hexUint(text string) uint64 {
	n, _ := strconv.ParseUint(strings.TrimPrefix(text, "0x"), 16, 64)
	return n
}

func abiString(data string, i int) string {
	offset := hexUint(abiWord(data, i))
	if offset == 0 || offset > uint64(len(data)/2) {
		return ""
	}
	d := strings.TrimPrefix(data, "0x")
	start := int(offset) * 2
	if start+64 > len(d) {
		return ""
	}
	n := int(hexUint(d[start : start+64]))
	valueStart := start + 64
	if n < 0 || n > 4096 || valueStart+n*2 > len(d) {
		return ""
	}
	raw, err := hex.DecodeString(d[valueStart : valueStart+n*2])
	if err != nil {
		return ""
	}
	return strings.ToValidUTF8(string(raw), "�")
}

// FlapCandidateFromLog decodes the narrow Flap TokenCreated ABI shape used in production.
func FlapCandidateFromLog(ev map[string]any) *Candidate {
	txHash := jsonString(ev, "transactionHash")
	logIndex := jsonString(ev, "logIndex")
	if logIndex == "" {
		logIndex = "0x0"
	}
	key := txHash + ":" + logIndex
	data := jsonString(ev, "data")
	meta := strings.TrimSpace(abiString(data, 6))
	if meta == "" {
		return nil
	}
	blockTS := int64(hexUint(abiWord(data, 0)))
	tokenWord := abiWord(data, 3)
	token := key
	if len(tokenWord) >= 40 {
		token = "0x" + tokenWord[len(tokenWord)-40:]
	}
	return &Candidate{Source: "bsc-flap", Chain: "bsc", Token: token, Key: strings.ToLower(token),
		Symbol: abiString(data, 5), MetadataRef: meta, UpstreamGateway: FlapGateway,
		EventTS: blockTS, EventKey: key}
}

func validHexWords(data string, minWords, maxWords int) bool {
	d, ok := strings.CutPrefix(data, "0x")
	if !ok || len(d) == 0 || len(d)%64 != 0 {
		return false
	}
	words := len(d) / 64
	if words < minWords || words > maxWords {
		return false
	}
	_, err := hex.DecodeString(d)
	return err == nil
}

// FlapLogCandidate applies the production field feed's strict log filter before ABI decoding.
func FlapLogCandidate(ev map[string]any) *Candidate {
	if removed, _ := ev["removed"].(bool); removed {
		return nil
	}
	if !strings.EqualFold(jsonString(ev, "address"), FlapPortal) {
		return nil
	}
	topics, _ := ev["topics"].([]any)
	if len(topics) == 0 || topics[0] != FlapTopic0 {
		return nil
	}
	data := jsonString(ev, "data")
	if !validHexWords(data, 7, 1024) {
		return nil
	}
	return FlapCandidateFromLog(ev)
}

func rootCID(ref string) string {
	if len(ref) == 0 || len(ref) > 4096 {
		return ""
	}
	clean := strings.SplitN(strings.SplitN(ref, "?", 2)[0], "#", 2)[0]
	c, path := SplitIPFSRef(clean)
	if c == "" || path != "" || len(c) > 100 || !SupportedRoot(c) {
		return ""
	}
	return c
}

func ImageHint(ref string) string {
	if len(ref) == 0 || len(ref) > maxEventRef {
		return ""
	}
	clean := strings.SplitN(strings.SplitN(ref, "?", 2)[0], "#", 2)[0]
	c, path := SplitIPFSRef(clean)
	if c == "" || !SupportedRoot(c) {
		return ""
	}
	if path != "" {
		return ImagePathRef(ref)
	}
	return "ipfs://" + c
}

func EventImage(event map[string]any) string {
	return ImageHint(jsonString(event, "image", "imageUri", "image_uri"))
}

// ParsePumpPortalEvent applies the production field feed's authoritative mint/metadata binding rules.
func ParsePumpPortalEvent(event map[string]any) (mint, metaCID, image, eventKey string, ok bool) {
	row := event
	if nested, yes := event["data"].(map[string]any); yes {
		row = nested
	}
	txType := jsonString(row, "txType")
	if txType != "" {
		if txType != "create" {
			return "", "", "", "", false
		}
	} else if jsonString(event, "type") != "new-token" {
		return "", "", "", "", false
	}
	mint = jsonString(row, "mint", "token")
	if !solanaMintRE.MatchString(mint) {
		return "", "", "", "", false
	}
	uri := strings.TrimSpace(jsonString(row, "uri", "metadataUri", "metadata_uri"))
	metaCID = rootCID(uri)
	image = EventImage(row)
	eventKey = jsonString(row, "signature")
	if eventKey == "" {
		eventKey = mint
	}
	return mint, metaCID, image, eventKey, true
}

func decodePumpCreateEvent(raw []byte) (string, string, bool) {
	if len(raw) < 8 || !bytes.Equal(raw[:8], pumpCreateDisc[:8]) {
		return "", "", false
	}
	pos := 8
	field := []byte(nil)
	for i := 0; i < 3; i++ {
		if pos+4 > len(raw) {
			return "", "", false
		}
		size := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if size > 4096 || pos+size > len(raw) {
			return "", "", false
		}
		field = raw[pos : pos+size]
		pos += size
	}
	if pos+32 > len(raw) {
		return "", "", false
	}
	mint := base58.Encode(raw[pos : pos+32])
	return mint, string(field), true
}

// PumpCreateEventsFromLogs extracts CreateEvent only when Program data occurs inside
// the pump.fun invocation stack.
func PumpCreateEventsFromLogs(lines []string) [][2]string {
	stack := []string{}
	out := [][2]string{}
	seen := map[[2]string]bool{}
	for _, line := range lines {
		switch {
		case strings.HasPrefix(line, "Program ") && strings.Contains(line, " invoke ["):
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				stack = append(stack, parts[1])
			}
		case len(stack) != 0 && (line == "Program "+stack[len(stack)-1]+" success" ||
			strings.HasPrefix(line, "Program "+stack[len(stack)-1]+" failed:")):
			stack = stack[:len(stack)-1]
		case len(stack) != 0 && stack[len(stack)-1] == PumpProgram && strings.HasPrefix(line, "Program data: "):
			raw, err := base64.StdEncoding.Strict().DecodeString(strings.TrimPrefix(line, "Program data: "))
			if err != nil {
				continue
			}
			mint, uri, ok := decodePumpCreateEvent(raw)
			pair := [2]string{mint, uri}
			if ok && !seen[pair] {
				seen[pair] = true
				out = append(out, pair)
			}
		}
	}
	return out
}

func ShrineCandidate(ev map[string]any, chain, source string, allowHint bool) *Candidate {
	if jsonString(ev, "type") != "new_launch" {
		return nil
	}
	token := strings.ToLower(strings.TrimSpace(jsonString(ev, "token")))
	if token == "" {
		return nil
	}
	meta := strings.TrimSpace(jsonString(ev, "meta", "metaUri"))
	image := EventImage(ev)
	if CIDFromRef(meta) == "" {
		if allowHint && image != "" {
			return &Candidate{Source: source, Chain: chain, Token: token, Key: token, ImageRef: image}
		}
		return nil
	}
	protocol := strings.ToUpper(jsonString(ev, "protocol", "launchpad"))
	upstream := ""
	if protocol == "FLAP" {
		upstream = FlapGateway
	}
	eventKey := jsonString(ev, "txHash")
	if eventKey == "" {
		eventKey = token
	}
	return &Candidate{Source: source, Chain: chain, Token: token, Key: token,
		Symbol: jsonString(ev, "symbol"), ImageRef: image, MetadataRef: meta,
		UpstreamGateway: upstream, EventTS: jsonInt(ev, "timestamp"), EventKey: eventKey}
}

func FourMemeStaticPath(ref string) string {
	if !strings.HasPrefix(ref, FourMemeCDN) {
		return ""
	}
	path := strings.TrimPrefix(ref, FourMemeCDN)
	if !staticPathRE.MatchString(path) || strings.Contains(path, "..") || strings.HasPrefix(path, "/") {
		return ""
	}
	return "/" + path
}

func FourMemeRows(data map[string]any) []Candidate {
	var rows []any
	switch value := data["data"].(type) {
	case []any:
		rows = value
	case map[string]any:
		for _, key := range []string{"list", "records"} {
			if list, ok := value[key].([]any); ok {
				rows = list
				break
			}
		}
	}
	out := []Candidate{}
	for i, item := range rows {
		if i >= 20 {
			break
		}
		row, ok := item.(map[string]any)
		if !ok {
			continue
		}
		addr := jsonString(row, "address", "tokenAddress")
		ref := jsonString(row, "imgUrl", "image", "logo", "img")
		if addr == "" || ref == "" {
			continue
		}
		if strings.HasPrefix(ref, "/") && !strings.HasPrefix(ref, "//") {
			ref = FourMemeCDN + strings.TrimPrefix(ref, "/")
		}
		out = append(out, Candidate{Source: "fourmeme", Chain: "bsc", Token: addr, Key: addr, ImageRef: ref})
	}
	return out
}

func NowReceived() (seenMS int64, receivedNS int64) {
	now := time.Now()
	return now.UnixNano() / int64(time.Millisecond), now.UnixNano()
}

func ValidEVMAddress(token string) bool {
	if !evmAddressRE.MatchString(token) {
		return false
	}
	return strings.TrimLeft(strings.ToLower(strings.TrimPrefix(token, "0x")), "0") != ""
}
