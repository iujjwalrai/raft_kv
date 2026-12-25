package raft

import "fmt"

// NodeID identifies one server in the cluster. Real IDs start at 1.
type NodeID uint64

// None means "no node", for example when a node has not voted yet.
const None NodeID = 0

// Entry is one command in the replicated log.
type Entry struct {
	Index uint64 // position in the log, starting at 1
	Term  uint64 // term of the leader that created it
	Data  []byte // the command itself; raft never looks inside
}

// HardState is what a node must save to disk before sending any message that
// depends on it.
type HardState struct {
	Term     uint64 // latest term this node has seen
	VotedFor NodeID // who it voted for in Term, or None
}

// MessageType says what a Message is for.
type MessageType uint8

// Values start at 1 so that a Message with no type set is never valid.
const (
	VoteRequest MessageType = iota + 1
	VoteResponse
	AppendRequest
	AppendResponse
	Forward
)

// String makes a MessageType readable in logs and simulator traces.
func (t MessageType) String() string {
	switch t {
	case VoteRequest:
		return "VoteRequest"
	case VoteResponse:
		return "VoteResponse"
	case AppendRequest:
		return "AppendRequest"
	case AppendResponse:
		return "AppendResponse"
	case Forward:
		return "Forward"
	default:
		return fmt.Sprintf("MessageType(%d)", uint8(t))
	}
}

// Message is anything one node sends to another. Which fields are used depends
// on Type.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	Term uint64 // the sender's current term

	// LogIndex and LogTerm point at one log entry:
	//   VoteRequest:    the candidate's last entry
	//   AppendRequest:  the entry just before Entries
	//   AppendResponse: the last entry that now matches, or, when Reject is
	//                   set, where the leader should try next (LogIndex only)
	LogIndex uint64
	LogTerm  uint64

	// Entries are what an AppendRequest asks to store; empty for a heartbeat.
	// In a Forward they are a client's commands, with only Data set.
	Entries []Entry
	Commit  uint64 // AppendRequest: the leader's commit index
	Reject  bool   // responses: the request was refused
}
