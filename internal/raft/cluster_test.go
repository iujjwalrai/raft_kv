package raft

import (
	"math/rand/v2"
	"testing"
)

// cluster runs several nodes in memory and carries messages between them.
type cluster struct {
	nodes  []*Node
	cutOff map[NodeID]bool // nodes whose messages are lost in both directions

	applied map[NodeID][]Entry // committed entries each node has handed over
}

func newCluster(t *testing.T, seed uint64) *cluster {
	t.Helper()
	c := &cluster{cutOff: map[NodeID]bool{}, applied: map[NodeID][]Entry{}}
	for id := NodeID(1); id <= 3; id++ {
		cfg := testConfig()
		cfg.ID = id
		cfg.Rand = rand.New(rand.NewPCG(seed, uint64(id)))
		n, err := NewNode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
	}
	return c
}

// tick moves every node by one tick and delivers all messages that follow.
func (c *cluster) tick() {
	for _, n := range c.nodes {
		c.handle(n.cfg.ID, n.Tick())
	}
}

// handle does the work in a node's output, and in the outputs that follow.
func (c *cluster) handle(id NodeID, out Output) {
	c.applied[id] = append(c.applied[id], out.Committed...)
	queue := out.Messages
	for len(queue) > 0 {
		m := queue[0]
		queue = queue[1:]
		if c.cutOff[m.From] || c.cutOff[m.To] {
			continue
		}
		out := c.nodes[m.To-1].Step(m)
		c.applied[m.To] = append(c.applied[m.To], out.Committed...)
		queue = append(queue, out.Messages...)
	}
}

// waitForLeader ticks until a connected node is leader, and returns it.
func (c *cluster) waitForLeader(t *testing.T) *Node {
	t.Helper()
	for range 1000 {
		c.tick()
		for _, n := range c.nodes {
			if n.role == Leader && !c.cutOff[n.cfg.ID] {
				return n
			}
		}
	}
	t.Fatal("no leader after 1000 ticks")
	return nil
}

func TestClusterKeepsOneLeader(t *testing.T) {
	for seed := range uint64(50) {
		c := newCluster(t, seed)
		leader := c.waitForLeader(t)
		term := leader.state.Term
		for range 200 {
			c.tick()
		}
		for _, n := range c.nodes {
			if n.state.Term != term || (n.role == Leader) != (n == leader) {
				t.Errorf("seed %d: node %d has role %d in term %d; want leader %d in term %d",
					seed, n.cfg.ID, n.role, n.state.Term, leader.cfg.ID, term)
			}
		}
	}
}

func TestClusterReplacesLostLeader(t *testing.T) {
	for seed := range uint64(50) {
		c := newCluster(t, seed)
		old := c.waitForLeader(t)
		oldTerm := old.state.Term

		c.cutOff[old.cfg.ID] = true
		leader := c.waitForLeader(t)
		if leader.state.Term <= oldTerm {
			t.Errorf("seed %d: new leader in term %d, want later than %d", seed, leader.state.Term, oldTerm)
		}
		if old.role != Leader {
			t.Errorf("seed %d: the old leader cannot know yet that it was replaced", seed)
		}

		c.cutOff[old.cfg.ID] = false
		c.tick()
		if old.role != Follower || old.state.Term != leader.state.Term {
			t.Errorf("seed %d: old leader has role %d in term %d, want follower in term %d",
				seed, old.role, old.state.Term, leader.state.Term)
		}
	}
}

func TestOldLeaderIsRefused(t *testing.T) {
	n := newTestNode(t)
	n.state.Term = 5
	n.elapsed = 5
	out := n.Step(Message{Type: AppendRequest, From: 2, To: 1, Term: 4})
	if len(out.Messages) != 1 {
		t.Fatalf("sent %d messages, want 1", len(out.Messages))
	}
	if m := out.Messages[0]; m.Type != AppendResponse || m.To != 2 || m.Term != 5 || !m.Reject {
		t.Errorf("reply = %+v, want a refusal in term 5", m)
	}
	if n.elapsed != 5 {
		t.Error("an old leader must not reset the timer")
	}
}

func TestCandidateFollowsLeaderOfSameTerm(t *testing.T) {
	n := newTestNode(t)
	startTestElection(t, n)
	n.Step(Message{Type: AppendRequest, From: 2, To: 1, Term: 1})
	want := HardState{Term: 1, VotedFor: 1}
	if n.role != Follower || n.state != want {
		t.Errorf("role = %d, state = %v; want follower, %v", n.role, n.state, want)
	}
}
