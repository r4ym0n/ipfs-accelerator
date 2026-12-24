// Package engine is the transitional owner of Acquisition task orchestration
// and Serving gateway behavior.
//
// It currently contains flight lifecycle, verified writeback orchestration,
// shared gateway reads, fallback and cache policy. These are implementation
// concerns inside the flattened Intake → Acquisition → Serving/Retention
// ownership model, not additional product layers. New work should narrow this
// package along those ownership boundaries rather than add more layers here.
package engine
