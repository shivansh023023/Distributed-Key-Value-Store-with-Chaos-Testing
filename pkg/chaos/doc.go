// Package chaos drives fault injection against an in-process cluster
// (partitions, message loss, delay, reordering, duplication, crash/restart)
// and verifies recorded client histories for linearizability. Implemented
// on Day 8.
package chaos
