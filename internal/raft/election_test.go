package raft

import "testing"

// startTestElection ticks a follower until it becomes a candidate.
func startTestElection(t *testing.T, n *Node) Output {
	t.Helper()
	for range 19 {
		if out := n.Tick(); n.role != Follower {
			return out
		}
	}
	t.Fatal("no election started")
	return Output{}
}

func TestElectionAsksOthersForVotes(t *testing.T) {
	n := newTestNode(t)
	n.log = logWithTerms(1, 2)
	out := startTestElection(t, n)
	if len(out.Messages) != 2 {
		t.Fatalf("sent %d messages, want 2", len(out.Messages))
	}
	for i, to := range []NodeID{2, 3} {
		m := out.Messages[i]
		if m.Type != VoteRequest || m.From != 1 || m.To != to || m.Term != 1 || m.LogIndex != 2 || m.LogTerm != 2 {
			t.Errorf("message %d = %+v, want a vote request to %d for log end 2, 2", i, m, to)
		}
	}
}

func TestVoteRequest(t *testing.T) {
	// The voter is in term 5 and its last entry has index 2 and term 3.
	tests := []struct {
		name     string
		votedFor NodeID
		term     uint64
		logIndex uint64
		logTerm  uint64
		want     bool
	}{
		{"same log", None, 5, 2, 3, true},
		{"longer log", None, 5, 3, 3, true},
		{"shorter log with a later term", None, 5, 1, 4, true},
		{"shorter log", None, 5, 1, 3, false},
		{"longer log with an older term", None, 5, 9, 2, false},
		{"already voted for the same node", 2, 5, 2, 3, true},
		{"already voted for another node", 3, 5, 2, 3, false},
		{"newer term clears the old vote", 3, 6, 2, 3, true},
		{"older term", None, 4, 2, 3, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t)
			n.log = logWithTerms(1, 3)
			n.state = HardState{Term: 5, VotedFor: tc.votedFor}
			n.elapsed = 5
			out := n.Step(Message{
				Type: VoteRequest, From: 2, To: 1, Term: tc.term,
				LogIndex: tc.logIndex, LogTerm: tc.logTerm,
			})
			if len(out.Messages) != 1 {
				t.Fatalf("sent %d messages, want 1", len(out.Messages))
			}
			m := out.Messages[0]
			if m.Type != VoteResponse || m.To != 2 || m.Term != max(5, tc.term) || m.Reject == tc.want {
				t.Errorf("reply = %+v, want vote granted = %v", m, tc.want)
			}
			if tc.want && (n.state.VotedFor != 2 || n.elapsed != 0) {
				t.Errorf("voted for %d, elapsed %d; want 2, 0", n.state.VotedFor, n.elapsed)
			}
			if !tc.want && n.elapsed != 5 {
				t.Error("refusing a vote must not reset the timer")
			}
		})
	}
}

func TestVoteCounting(t *testing.T) {
	yes := func(from NodeID, term uint64) Message {
		return Message{Type: VoteResponse, From: from, To: 1, Term: term}
	}
	no := yes(2, 1)
	no.Reject = true

	// With 5 nodes, a candidate needs 2 votes besides its own.
	tests := []struct {
		name string
		in   []Message
		want Role
	}{
		{"majority wins", []Message{yes(2, 1), yes(3, 1)}, Leader},
		{"one vote is not enough", []Message{yes(2, 1)}, Candidate},
		{"same vote twice counts once", []Message{yes(2, 1), yes(2, 1)}, Candidate},
		{"refusals do not count", []Message{no, yes(3, 1)}, Candidate},
		{"votes from an old term do not count", []Message{yes(2, 0), yes(3, 0)}, Candidate},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.Peers = []NodeID{1, 2, 3, 4, 5}
			n, err := NewNode(cfg)
			if err != nil {
				t.Fatal(err)
			}
			startTestElection(t, n)
			for _, m := range tc.in {
				n.Step(m)
			}
			if n.role != tc.want {
				t.Errorf("role = %d, want %d", n.role, tc.want)
			}
		})
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	cfg := testConfig()
	cfg.Peers = []NodeID{1}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	startTestElection(t, n)
	if n.role != Leader {
		t.Errorf("role = %d, want leader", n.role)
	}
}
