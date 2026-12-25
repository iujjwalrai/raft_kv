package raft

import (
	"slices"
	"testing"
)

// newTestLeader returns node 1 as leader of term 3. Its log has entries of the
// given terms, and then the empty entry that every new leader adds.
func newTestLeader(t *testing.T, terms ...uint64) *Node {
	t.Helper()
	n := newTestFollower(t, terms...)
	n.becomeLeader()
	n.output(n.state) // drop the first messages
	return n
}

// replyFrom is a follower's answer in term 3.
func replyFrom(id NodeID, index uint64, reject bool) Message {
	return Message{Type: AppendResponse, From: id, To: 1, Term: 3, LogIndex: index, Reject: reject}
}

func TestLeaderCommitsOnlyItsOwnTerm(t *testing.T) {
	n := newTestLeader(t, 1, 2) // index 3 is the leader's own entry
	n.Step(replyFrom(2, 2, false))
	if n.log.committed != 0 {
		t.Errorf("committed = %d, but a majority has only entries from older terms", n.log.committed)
	}
	out := n.Step(replyFrom(2, 3, false))
	if n.log.committed != 3 || len(out.Committed) != 3 {
		t.Errorf("committed = %d, to apply = %v; want all 3", n.log.committed, out.Committed)
	}
}

func TestLeaderNeedsMajorityToCommit(t *testing.T) {
	cfg := testConfig()
	cfg.Peers = []NodeID{1, 2, 3, 4, 5}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.state.Term = 3
	n.becomeLeader()
	for _, m := range []Message{replyFrom(2, 1, false), replyFrom(2, 1, false), replyFrom(3, 1, true)} {
		n.Step(m)
		if n.log.committed != 0 {
			t.Fatal("committed with only 2 copies out of 5")
		}
	}
	n.Step(replyFrom(3, 1, false))
	if n.log.committed != 1 {
		t.Error("not committed with 3 copies out of 5")
	}
}

func TestLeaderGoesBackAfterRefusal(t *testing.T) {
	n := newTestLeader(t, 1, 1, 2)
	out := n.Step(replyFrom(2, 1, true))
	if len(out.Messages) != 1 {
		t.Fatalf("sent %d messages, want 1", len(out.Messages))
	}
	if m := out.Messages[0]; m.To != 2 || m.LogIndex != 1 || m.LogTerm != 1 || len(m.Entries) != 3 {
		t.Errorf("sent %+v, want the 3 entries after index 1", m)
	}

	n.Step(replyFrom(2, 4, false))
	if out := n.Step(replyFrom(2, 1, true)); len(out.Messages) != 0 || n.next[2] != 5 {
		t.Errorf("a late refusal moved next back to %d", n.next[2])
	}
}

func TestLeaderIgnoresRepliesFromOldTerm(t *testing.T) {
	n := newTestLeader(t)
	m := replyFrom(2, 1, false)
	m.Term = 2
	n.Step(m)
	if n.match[2] != 0 {
		t.Errorf("match = %d, want 0", n.match[2])
	}
}

func TestClusterRepairsDifferentLogs(t *testing.T) {
	for seed := range uint64(50) {
		c := newCluster(t, seed)
		for i, terms := range [][]uint64{{1, 1, 2, 2}, {1, 1, 3}, {1}} {
			c.nodes[i].log = logWithTerms(terms...)
			c.nodes[i].state.Term = 3
		}
		leader := c.waitForLeader(t)
		for range 5 {
			c.tick()
		}
		want := termsOf(leader.log)
		for _, n := range c.nodes {
			if got := termsOf(n.log); !slices.Equal(got, want) {
				t.Errorf("seed %d: node %d has terms %v, leader has %v", seed, n.cfg.ID, got, want)
			}
			if len(c.applied[n.cfg.ID]) != len(want) {
				t.Errorf("seed %d: node %d applied %d entries, want %d", seed, n.cfg.ID, len(c.applied[n.cfg.ID]), len(want))
			}
		}
	}
}
