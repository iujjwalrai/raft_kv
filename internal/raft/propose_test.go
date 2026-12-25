package raft

import (
	"errors"
	"slices"
	"testing"
)

func (c *cluster) propose(t *testing.T, id NodeID, command string) {
	t.Helper()
	out, err := c.nodes[id-1].Propose([]byte(command))
	if err != nil {
		t.Fatal(err)
	}
	c.handle(id, out)
}

// commands lists what a node has applied, without the leaders' empty entries.
func (c *cluster) commands(id NodeID) []string {
	var commands []string
	for _, e := range c.applied[id] {
		if len(e.Data) > 0 {
			commands = append(commands, string(e.Data))
		}
	}
	return commands
}

func TestCommandsReachEveryNode(t *testing.T) {
	c := newCluster(t, 1)
	c.waitForLeader(t)
	c.tick()
	// One of these nodes is the leader, and the other two must forward.
	c.propose(t, 1, "a")
	c.propose(t, 2, "b")
	c.propose(t, 3, "c")
	c.tick()
	for id := NodeID(1); id <= 3; id++ {
		if got, want := c.commands(id), []string{"a", "b", "c"}; !slices.Equal(got, want) {
			t.Errorf("node %d applied %v, want %v", id, got, want)
		}
	}
}

func TestCutOffLeaderLosesUncommittedCommand(t *testing.T) {
	for seed := range uint64(50) {
		c := newCluster(t, seed)
		old := c.waitForLeader(t).cfg.ID
		c.propose(t, old, "set 500")
		c.tick()

		c.cutOff[old] = true
		c.propose(t, old, "add 100")
		if got, want := c.commands(old), []string{"set 500"}; !slices.Equal(got, want) {
			t.Fatalf("seed %d: cut off leader applied %v, want %v", seed, got, want)
		}
		c.propose(t, c.waitForLeader(t).cfg.ID, "subtract 50")

		c.cutOff[old] = false
		for range 5 {
			c.tick()
		}
		for id := NodeID(1); id <= 3; id++ {
			if got, want := c.commands(id), []string{"set 500", "subtract 50"}; !slices.Equal(got, want) {
				t.Errorf("seed %d: node %d applied %v, want %v", seed, id, got, want)
			}
		}
	}
}

func TestProposeWithoutLeader(t *testing.T) {
	n := newTestNode(t)
	if _, err := n.Propose([]byte("a")); !errors.Is(err, ErrNoLeader) {
		t.Errorf("new node: err = %v, want ErrNoLeader", err)
	}
	n.Step(Message{Type: AppendRequest, From: 2, To: 1, Term: 1})
	if _, err := n.Propose([]byte("a")); err != nil {
		t.Errorf("with a leader: err = %v, want nil", err)
	}
	startTestElection(t, n)
	if _, err := n.Propose([]byte("a")); !errors.Is(err, ErrNoLeader) {
		t.Errorf("candidate: err = %v, want ErrNoLeader", err)
	}
}

func TestForwardToOldLeaderIsDropped(t *testing.T) {
	n := newTestFollower(t, 1)
	out := n.Step(Message{Type: Forward, From: 2, To: 1, Term: 3, Entries: []Entry{{Data: []byte("a")}}})
	if len(out.Messages) != 0 || n.log.lastIndex() != 1 {
		t.Errorf("sent %v, last index %d; want nothing done", out.Messages, n.log.lastIndex())
	}
}
