// Package kv is a linearizable key-value store replicated with Raft.
//
// Server is the replicated state machine: Get, Put, Append, and Delete,
// all ordered through the Raft log, with exactly-once writes via
// (ClientID, SeqNum) sessions that are part of the replicated state and of
// every snapshot. Client finds the leader, follows redirects, and retries
// each operation with the same (ClientID, SeqNum) until it commits.
package kv
