package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// ErrNoLeader means the node knows no leader now, so the client should try again.
var ErrNoLeader = errors.New("raft: no known leader")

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

	// Entries must be saved to disk too. They replace any saved entries from
	// Entries[0].Index onwards.
	Entries []Entry

	Messages  []Message // send these, but only after the saves above are done
	Committed []Entry   // apply these to the key-value data, in this order
}

// Node is one server's raft state. It is not safe for concurrent use.
type Node struct {
	cfg    Config
	role   Role
	leader NodeID // leader of the current term, or None if not known
	state  HardState
	log    *raftLog

	applied uint64 // highest index already handed over in Output.Committed

	votes map[NodeID]bool // who voted for this node in the current term

	// Used only by a leader, for each node in the cluster.
	next  map[NodeID]uint64 // index of the next entry to send to it
	match map[NodeID]uint64 // highest index known to be stored on it

	// Work waiting to go out in the next Output.
	msgs       []Message
	newEntries []Entry

	elapsed int // ticks since the timer was reset, or since a leader's last heartbeat
	timeout int // ticks to wait before starting an election
}

// NewNode returns a follower in term 0.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.Peers = slices.Clone(cfg.Peers)
	n := &Node{cfg: cfg, log: newLog()}
	n.resetTimer()
	return n, nil
}

// Tick tells the node that one unit of time has passed.
func (n *Node) Tick() Output {
	before := n.state
	n.elapsed++
	switch {
	case n.role == Leader && n.elapsed >= n.cfg.HeartbeatTicks:
		n.sendAppends()
	case n.role != Leader && n.elapsed >= n.timeout:
		n.startElection()
	}
	return n.output(before)
}

// Step gives the node one message from another node.
func (n *Node) Step(m Message) Output {
	before := n.state
	if m.Term > n.state.Term {
		n.becomeFollower(m.Term)
	}
	switch m.Type {
	case VoteRequest:
		n.handleVoteRequest(m)
	case VoteResponse:
		n.handleVoteResponse(m)
	case AppendRequest:
		n.handleAppendRequest(m)
	case AppendResponse:
		n.handleAppendResponse(m)
	case Forward:
		n.handleForward(m)
	}
	return n.output(before)
}

// Propose asks the cluster to run a command. A follower forwards it to the
// leader. No error does not mean success: the command is safe only when it
// comes back in Output.Committed. Data must not be empty.
func (n *Node) Propose(data []byte) (Output, error) {
	if n.leader == None {
		return Output{}, ErrNoLeader
	}
	if n.role == Leader {
		n.addEntry(data)
		n.sendAppends()
	} else {
		n.send(Message{Type: Forward, To: n.leader, Entries: []Entry{{Data: data}}})
	}
	return n.output(n.state), nil
}

// handleForward adds commands sent by a follower. A node that is no longer
// leader drops them, and the client has to try again.
func (n *Node) handleForward(m Message) {
	if n.role != Leader {
		return
	}
	for _, e := range m.Entries {
		n.addEntry(e.Data)
	}
	n.sendAppends()
}

// startElection asks every other node for its vote.
func (n *Node) startElection() {
	n.becomeCandidate()
	if n.hasMajority() { // a cluster of one needs no other votes
		n.becomeLeader()
		return
	}
	n.sendToOthers(Message{
		Type:     VoteRequest,
		LogIndex: n.log.lastIndex(),
		LogTerm:  n.log.lastTerm(),
	})
}

// handleVoteRequest votes yes only if the request is from the current term,
// this node has not voted for someone else, and the candidate's log is not
// behind ours.
func (n *Node) handleVoteRequest(m Message) {
	free := n.state.VotedFor == None || n.state.VotedFor == m.From
	granted := m.Term == n.state.Term && free && n.isUpToDate(m.LogIndex, m.LogTerm)
	if granted {
		n.state.VotedFor = m.From
		n.resetTimer()
	}
	n.send(Message{Type: VoteResponse, To: m.From, Reject: !granted})
}

// isUpToDate reports whether a log ending at this entry is at least as new as
// ours. The later term wins; if the terms are equal, the longer log wins.
func (n *Node) isUpToDate(index, term uint64) bool {
	if term != n.log.lastTerm() {
		return term > n.log.lastTerm()
	}
	return index >= n.log.lastIndex()
}

func (n *Node) handleVoteResponse(m Message) {
	if n.role != Candidate || m.Term != n.state.Term || m.Reject {
		return
	}
	n.votes[m.From] = true
	if n.hasMajority() {
		n.becomeLeader()
	}
}

// handleAppendRequest stores entries from the leader of the current term. They
// are refused if our log does not match the leader's just before them. An old
// leader is refused too, and learns the newer term from the reply.
func (n *Node) handleAppendRequest(m Message) {
	if m.Term < n.state.Term {
		n.send(Message{Type: AppendResponse, To: m.From, Reject: true})
		return
	}
	if n.role == Leader {
		return // a term has only one leader, so this cannot be a real request
	}
	n.role = Follower
	n.leader = m.From
	n.resetTimer()

	if term, ok := n.log.term(m.LogIndex); !ok || term != m.LogTerm {
		// Index 0 always matches, so LogIndex is at least 1 here.
		next := min(m.LogIndex-1, n.log.lastIndex())
		n.send(Message{Type: AppendResponse, To: m.From, Reject: true, LogIndex: next})
		return
	}
	n.newEntries = append(n.newEntries, n.log.merge(m.Entries)...)
	matched := m.LogIndex + uint64(len(m.Entries))
	// Entries after matched may still differ from the leader's, so stop there.
	n.log.commitTo(min(m.Commit, matched))
	n.send(Message{Type: AppendResponse, To: m.From, LogIndex: matched})
}

// handleAppendResponse records what a follower has stored. After a refusal it
// tries again from the earlier index that the follower asked for.
func (n *Node) handleAppendResponse(m Message) {
	if n.role != Leader || m.Term != n.state.Term {
		return
	}
	if m.Reject {
		// Replies can arrive late, so never go back over stored entries, and
		// ignore a refusal that asks for nothing earlier.
		next := max(m.LogIndex, n.match[m.From]) + 1
		if next < n.next[m.From] {
			n.next[m.From] = next
			n.sendAppend(m.From)
		}
		return
	}
	if m.LogIndex > n.match[m.From] {
		n.match[m.From] = m.LogIndex
		n.next[m.From] = m.LogIndex + 1
		n.commitMajority()
	}
}

// commitMajority commits the highest entry stored on a majority. That entry
// must be from the leader's own term: an older one can still be replaced, even
// when a majority has it. Entries before it are committed along with it.
func (n *Node) commitMajority() {
	var stored []uint64
	for _, id := range n.cfg.Peers {
		stored = append(stored, n.match[id])
	}
	slices.Sort(stored)
	index := stored[(len(stored)-1)/2] // a majority has at least this much
	if term, ok := n.log.term(index); ok && term == n.state.Term {
		n.log.commitTo(index)
	}
}

// addEntry puts a new command in the leader's own log.
func (n *Node) addEntry(data []byte) {
	e := Entry{Index: n.log.lastIndex() + 1, Term: n.state.Term, Data: data}
	n.log.add(e)
	n.newEntries = append(n.newEntries, e)
	n.match[n.cfg.ID] = e.Index
	n.commitMajority() // a cluster of one commits at once
}

// sendAppends sends every other node the entries it is missing. With nothing
// to send, the message still works as a heartbeat.
func (n *Node) sendAppends() {
	n.elapsed = 0
	for _, id := range n.cfg.Peers {
		if id != n.cfg.ID {
			n.sendAppend(id)
		}
	}
}

func (n *Node) sendAppend(to NodeID) {
	before := n.next[to] - 1
	term, _ := n.log.term(before)
	n.send(Message{
		Type:     AppendRequest,
		To:       to,
		LogIndex: before,
		LogTerm:  term,
		Entries:  n.log.entriesFrom(before + 1),
		Commit:   n.log.committed,
	})
}

func (n *Node) hasMajority() bool {
	return len(n.votes) > len(n.cfg.Peers)/2
}

// becomeFollower moves to a newer term, in which this node has not voted. It
// leaves the timer alone, as a higher term does not prove there is a leader.
func (n *Node) becomeFollower(term uint64) {
	n.role = Follower
	n.leader = None
	n.state = HardState{Term: term, VotedFor: None}
}

// becomeCandidate starts a new term and votes for this node.
func (n *Node) becomeCandidate() {
	n.role = Candidate
	n.leader = None
	n.state = HardState{Term: n.state.Term + 1, VotedFor: n.cfg.ID}
	n.votes = map[NodeID]bool{n.cfg.ID: true}
	n.resetTimer()
}

// becomeLeader adds an entry with no data, because entries from older terms can
// only be committed along with one from this term. Sending it at once also stops
// other nodes from starting elections.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	n.next = map[NodeID]uint64{}
	n.match = map[NodeID]uint64{}
	for _, id := range n.cfg.Peers {
		n.next[id] = n.log.lastIndex() + 1
	}
	n.addEntry(nil)
	n.sendAppends()
}

// send queues a message, filling in the sender and its term.
func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	m.Term = n.state.Term
	n.msgs = append(n.msgs, m)
}

func (n *Node) sendToOthers(m Message) {
	for _, id := range n.cfg.Peers {
		if id != n.cfg.ID {
			m.To = id
			n.send(m)
		}
	}
}

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

// output reports what changed since before, and hands over the waiting work.
func (n *Node) output(before HardState) Output {
	out := Output{Entries: n.newEntries, Messages: n.msgs}
	n.newEntries, n.msgs = nil, nil
	if n.state != before {
		state := n.state
		out.HardState = &state
	}
	if count := n.log.committed - n.applied; count > 0 {
		out.Committed = n.log.entriesFrom(n.applied + 1)[:count]
		n.applied = n.log.committed
	}
	return out
}
