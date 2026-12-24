// Package pinning owns the L3 preheat persistence lifecycle.
//
// It expresses verified content that should remain in the local Kubo node:
// pin/add RPCs, in-flight deduplication, bounded result retention and refresh
// supervision. It does not fetch blocks, interpret token metadata or serve
// user traffic; those remain in the retrieval, control-plane and gateway
// layers.
package pinning
