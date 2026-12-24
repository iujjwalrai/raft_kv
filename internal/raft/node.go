package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// Role is what a node is doing in its current term.
type Role uint8

// A new node starts as a Follower, so Follower is the zero value.
const (
	Follower Role = iota
	Candidate
	Leader
)

// Config holds the settings a node needs to start.
type Config struct {
	ID    NodeID
	Peers []NodeID // every node in the cluster, including this one

	// ElectionTicks is the shortest wait before starting an election. The real
	// wait is random, from ElectionTicks to 2*ElectionTicks-1.
	ElectionTicks  int
	HeartbeatTicks int // ticks between a leader's heartbeats

	// Rand picks the random waits. The same seed gives the same run.
	Rand *rand.Rand
}

func (c Config) validate() error {
	switch {
	case c.ID == None:
		return errors.New("raft: node id must not be 0")
	case slices.Contains(c.Peers, None):
		return errors.New("raft: peer id must not be 0")
	case !slices.Contains(c.Peers, c.ID):
		return fmt.Errorf("raft: peers must include this node's id %d", c.ID)
	case c.HeartbeatTicks < 1:
		return errors.New("raft: heartbeat ticks must be at least 1")
	case c.ElectionTicks <= c.HeartbeatTicks:
		return errors.New("raft: election ticks must be more than heartbeat ticks")
	case c.Rand == nil:
		return errors.New("raft: rand must be set")
	}
	return nil
}

// Output is the work the caller must do after a Tick or Step.
type Output struct {
	HardState *HardState // save this to disk; nil if nothing changed
}

// Node is one server's raft state. It is not safe for concurrent use.
type Node struct {
	cfg   Config
	role  Role
	state HardState

	elapsed int // ticks since the election timer was last reset
	timeout int // ticks to wait before starting an election
}

// NewNode returns a follower in term 0.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.Peers = slices.Clone(cfg.Peers)
	n := &Node{cfg: cfg}
	n.resetTimer()
	return n, nil
}

// Tick tells the node that one unit of time has passed.
func (n *Node) Tick() Output {
	before := n.state
	if n.role != Leader {
		n.elapsed++
		if n.elapsed >= n.timeout {
			n.becomeCandidate()
		}
	}
	return n.output(before)
}

// Step gives the node one message from another node.
func (n *Node) Step(m Message) Output {
	before := n.state
	if m.Term > n.state.Term {
		n.becomeFollower(m.Term)
	}
	return n.output(before)
}

// becomeFollower moves to a newer term, in which this node has not voted. It
// leaves the timer alone, as a higher term does not prove there is a leader.
func (n *Node) becomeFollower(term uint64) {
	n.role = Follower
	n.state = HardState{Term: term, VotedFor: None}
}

// becomeCandidate starts a new term and votes for this node.
func (n *Node) becomeCandidate() {
	n.role = Candidate
	n.state = HardState{Term: n.state.Term + 1, VotedFor: n.cfg.ID}
	n.resetTimer()
}

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

// output reports what changed since before.
func (n *Node) output(before HardState) Output {
	if n.state == before {
		return Output{}
	}
	state := n.state
	return Output{HardState: &state}
}
