package bsc

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/trie"
)

const (
	extraVanity = 32
	extraSeal   = 65

	// maxFutureBlockTime is how far ahead of the local clock a block may be.
	maxFutureBlockTime = 15 * time.Second
)

var (
	diffInTurn = big.NewInt(2)
	diffNoTurn = big.NewInt(1)

	errMissingSignature  = errors.New("extra-data seal missing")
	errInvalidDifficulty = errors.New("invalid difficulty")
	errFutureBlock       = errors.New("block in the future")
	errWrongSigner       = errors.New("seal signer does not match coinbase")
)

// verifyHeader performs the stateless subset of Parlia header checks: field
// sanity, timestamp bound and that the seal was produced by the coinbase.
// Validator-set membership is not checked; downstream nodes do full validation.
func verifyHeader(h *types.Header, chainID *big.Int, now time.Time) (common.Address, error) {
	if err := h.SanityCheck(); err != nil {
		return common.Address{}, err
	}
	if len(h.Extra) < extraVanity+extraSeal {
		return common.Address{}, errMissingSignature
	}
	if h.Difficulty == nil || (h.Difficulty.Cmp(diffInTurn) != 0 && h.Difficulty.Cmp(diffNoTurn) != 0) {
		return common.Address{}, errInvalidDifficulty
	}
	if time.UnixMilli(int64(h.MilliTimestamp())).After(now.Add(maxFutureBlockTime)) {
		return common.Address{}, errFutureBlock
	}
	signer, err := recoverSigner(h, chainID)
	if err != nil {
		return common.Address{}, err
	}
	if signer != h.Coinbase {
		return signer, fmt.Errorf("%w: signer %s coinbase %s", errWrongSigner, signer, h.Coinbase)
	}
	return signer, nil
}

func recoverSigner(h *types.Header, chainID *big.Int) (common.Address, error) {
	sig := h.Extra[len(h.Extra)-extraSeal:]
	pub, err := crypto.Ecrecover(types.SealHash(h, chainID).Bytes(), sig)
	if err != nil {
		return common.Address{}, err
	}
	var signer common.Address
	copy(signer[:], crypto.Keccak256(pub[1:])[12:])
	return signer, nil
}

// verifyBody checks that the body matches the roots committed in the header.
func verifyBody(b *types.Block) error {
	if hash := types.CalcUncleHash(b.Uncles()); hash != b.UncleHash() {
		return fmt.Errorf("uncle hash mismatch: have %x want %x", hash, b.UncleHash())
	}
	if hash := types.DeriveSha(b.Transactions(), trie.NewStackTrie(nil)); hash != b.TxHash() {
		return fmt.Errorf("tx root mismatch: have %x want %x", hash, b.TxHash())
	}
	return nil
}
