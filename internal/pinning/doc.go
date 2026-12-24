// Package pinning implements Serving/Retention details.
//
// It expresses verified content that should remain in the local Kubo node:
// pin/add RPCs, in-flight deduplication, bounded result retention and refresh
// supervision. It is not a separate product layer and does not fetch blocks,
// interpret token metadata or serve user traffic.
package pinning
