package retrieval

import (
	"log/slog"
	"os"

	"github.com/ipfs/go-cid"
)

// MaxBytes is the transport layer's default bounded file budget.
const MaxBytes = 4 << 20

var writeLog = slog.New(slog.NewJSONHandler(os.Stdout, nil))

// Supported is the CID shape accepted by the verified retrieval transport.
func Supported(c cid.Cid) bool {
	p := c.Prefix()
	return p.MhType == 0x12 && p.MhLength == 32 && (c.Type() == cid.Raw || c.Type() == cid.DagProtobuf)
}
