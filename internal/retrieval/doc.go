// Package retrieval implements Acquisition transport details.
//
// It connects to configured Bitswap providers, races and batches verified
// block requests, maintains provider health and validates complete bounded
// UnixFS block sets. It is not a separate product layer and does not know
// about token metadata, preheat pin intent, user-facing HTTP semantics or
// copycat cache policy.
package retrieval
