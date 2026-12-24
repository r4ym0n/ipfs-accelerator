package retrieval

import (
	"bytes"
	"errors"
	"io"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	car "github.com/ipld/go-car/v2"
)

// CARJob is a root CID plus the complete CAR bytes that claim to contain it.
type CARJob struct {
	ID, CID string
	Car     []byte
}

// ValidateCAR validates the default bounded CAR before the first write.
func ValidateCAR(j CARJob) ([]blocks.Block, error) {
	return validateCARBudget(j, MaxBytes, 65536, 0, 128)
}

// ValidateCARLimit validates a CAR with an explicit payload budget.
func ValidateCARLimit(j CARJob, limit int) ([]blocks.Block, error) {
	return validateCARBudget(j, limit, 262144, 65536, 4096)
}

// Validate the entire CAR before the first RPC. Reject unrelated or missing blocks.
func validateCARBudget(j CARJob, limit, carSlack, encodedSlack, sectionSlack int) ([]blocks.Block, error) {
	root, e := cid.Decode(j.CID)
	if e != nil {
		return nil, e
	}
	if len(j.Car) > limit+carSlack {
		return nil, errors.New("CAR size")
	}
	br, e := car.NewBlockReader(bytes.NewReader(j.Car), car.MaxAllowedSectionSize(uint64(limit+sectionSlack)))
	if e != nil {
		return nil, e
	}
	if br.Version != 1 || len(br.Roots) != 1 || !root.Equals(br.Roots[0]) {
		return nil, errors.New("unexpected root or version")
	}
	found := map[cid.Cid]blocks.Block{}
	total := 0
	for {
		b, e := br.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, e
		}
		c := b.Cid()
		p := c.Prefix()
		total += len(b.RawData())
		if found[c] != nil || len(found) >= 64 || total > limit+encodedSlack || p.MhType != 0x12 || p.MhLength != 32 || (c.Type() != cid.Raw && c.Type() != cid.DagProtobuf) {
			return nil, errors.New("invalid block set")
		}
		found[c] = b
	}
	return ValidateLimit(root, found, limit)
}
