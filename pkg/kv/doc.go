// Package kv implements the replicated key-value state machine that sits on
// top of Raft: Get/Put/Append/Delete commands, client sessions keyed by
// (ClientID, SeqNum) for exactly-once semantics, and snapshot
// serialization. Implemented on Day 7.
package kv
