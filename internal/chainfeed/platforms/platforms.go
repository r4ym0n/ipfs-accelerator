// Package platforms decodes launchpad-specific creation hints from NewBlock calldata.
package platforms

import (
	"fmt"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"ipfs-accelerator/internal/chainfeed/calldata"
)

const (
	KindMetadata = "metadata"
	KindUnknown  = "unknown"

	FourMemeCreateTokenSelector = "0x519ebb10"
)

var (
	FourMemeTokenManager2 = common.HexToAddress("0x5c952063c7fc8610FFDB798152D69F0B9550762b")
	GraFunTokenSale       = common.HexToAddress("0x8341b19a2A602eAE0f22633b6da12E1B016E6451")
)

// DefaultFlapSelectors returns the validated creation calldata whitelist.
func DefaultFlapSelectors() map[string]bool {
	return map[string]bool{
		"0x8cb5772c": true, "0x1b806220": true, "0x87ef5b30": true,
		"0x545be139": true, "0xf752ef6c": true, "0x101e8952": true,
	}
}

type Hit struct {
	Platform        string
	Kind            string
	CID             string
	RequestID       string
	UpstreamGateway string
	Extractor       string
	Selector        string
	Filtered        bool
}

type Decoder interface {
	Name() string
	Decode(tx *types.Transaction) (Hit, bool)
}

type Flap struct {
	Selectors map[string]bool
}

func (d Flap) Name() string { return "flap" }

func (d Flap) Decode(tx *types.Transaction) (Hit, bool) {
	cid, extractor := calldata.ExtractCalldata(tx)
	if cid == "" {
		return Hit{}, false
	}
	selector := calldata.SelectorHex(tx.Data())
	return Hit{
		Platform: d.Name(), Kind: KindMetadata, CID: cid,
		UpstreamGateway: "https://flap.mypinata.cloud",
		Extractor:       extractor, Selector: selector, Filtered: !d.Selectors[selector],
	}, true
}

type FourMeme struct{}

func (d FourMeme) Name() string { return "fourmeme" }

func (d FourMeme) Decode(tx *types.Transaction) (Hit, bool) {
	if tx.To() == nil || *tx.To() != FourMemeTokenManager2 {
		return Hit{}, false
	}
	requestID, ok := CreateTokenRequestID(tx.Data())
	if !ok {
		return Hit{}, false
	}
	return Hit{
		Platform: d.Name(), Kind: KindUnknown, RequestID: requestID.String(),
		Extractor: "createToken-args", Selector: calldata.SelectorHex(tx.Data()),
	}, true
}

// CreateTokenRequestID decodes TokenManager2.createToken(bytes,bytes). The
// first bytes argument is itself ABI data whose first dynamic struct field is
// the platform request ID. This layout was verified against mainnet transaction
// 0xb409c3b36e58564d8ae70a0a485cdee902efcbeff37628be37724df259858085.
func CreateTokenRequestID(data []byte) (*big.Int, bool) {
	if len(data) < 4+64 || calldata.SelectorHex(data) != FourMemeCreateTokenSelector {
		return nil, false
	}
	args := data[4:]
	argsOff, ok := abiOffsetAt(args, 0)
	if !ok || argsOff+32 > len(args) {
		return nil, false
	}
	argsLen, ok := abiUintAt(args, argsOff)
	if !ok || argsLen > len(args)-argsOff-32 {
		return nil, false
	}
	payload := args[argsOff+32 : argsOff+32+argsLen]
	innerOff, ok := abiOffsetAt(payload, 0)
	if !ok || innerOff+32 > len(payload) {
		return nil, false
	}
	return new(big.Int).SetBytes(payload[innerOff : innerOff+32]), true
}

func abiOffsetAt(data []byte, off int) (int, bool) {
	v, ok := abiUintAt(data, off)
	if !ok {
		return 0, false
	}
	return v, true
}

func abiUintAt(data []byte, off int) (int, bool) {
	if off < 0 || off+32 > len(data) {
		return 0, false
	}
	v := new(big.Int).SetBytes(data[off : off+32])
	if !v.IsUint64() {
		return 0, false
	}
	n := v.Uint64()
	if n > uint64(len(data)) {
		return 0, false
	}
	return int(n), true
}

// GraFun is a conservative plaintext-CID decoder. Its current BSC contract is
// unverified and the documentation domain is no longer resolvable, so there is
// no reliable selector whitelist yet; direct calldata carrying a CID is still
// useful as a speculative hint.
type GraFun struct{}

func (d GraFun) Name() string { return "grafun" }

func (d GraFun) Decode(tx *types.Transaction) (Hit, bool) {
	if tx.To() == nil || *tx.To() != GraFunTokenSale {
		return Hit{}, false
	}
	cid, extractor := calldata.ExtractCalldata(tx)
	if cid == "" {
		return Hit{}, false
	}
	return Hit{
		Platform: d.Name(), Kind: KindMetadata, CID: cid,
		Extractor: extractor, Selector: calldata.SelectorHex(tx.Data()),
	}, true
}

func Enabled(spec string, flapSelectors map[string]bool) ([]Decoder, error) {
	if strings.TrimSpace(spec) == "" {
		spec = "flap,fourmeme,grafun"
	}
	var out []Decoder
	for _, name := range strings.Split(spec, ",") {
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "flap":
			out = append(out, Flap{Selectors: flapSelectors})
		case "fourmeme", "four.meme", "four":
			out = append(out, FourMeme{})
		case "grafun", "gra.fun":
			out = append(out, GraFun{})
		case "":
		default:
			return nil, fmt.Errorf("unknown platform decoder %q", name)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no platform decoders enabled")
	}
	return out, nil
}

func Names(decoders []Decoder) []string {
	out := make([]string, 0, len(decoders))
	for _, d := range decoders {
		out = append(out, d.Name())
	}
	return out
}
