// Package retrieval owns the L2 direct-content transport.
//
// It connects to configured Bitswap providers, races and batches verified
// block requests, maintains provider health, validates complete bounded
// UnixFS block sets and CARs, and writes verified blocks into the local Kubo
// node. It does not know about token metadata, preheat pin intent,
// user-facing HTTP semantics or copycat cache policy.
package retrieval
