// Package raft implements the Raft consensus algorithm as a pure state machine.
//
// It does no input or output: no clock, network, disk or goroutines. The caller
// feeds it ticks and messages, and it returns what to save, send and apply. This
// lets the real server and the fault simulator run the same code.
package raft
