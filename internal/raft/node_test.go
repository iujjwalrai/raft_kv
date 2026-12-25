package raft

import (
	"math/rand/v2"
	"testing"
)

func testConfig() Config {
	return Config{
		ID:             1,
		Peers:          []NodeID{1, 2, 3},
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Rand:           rand.New(rand.NewPCG(1, 1)),
	}
}

func newTestNode(t *testing.T) *Node {
	t.Helper()
	n, err := NewNode(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNewNodeRejectsBadConfig(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Config)
	}{
		{"id is 0", func(c *Config) { c.ID = None }},
		{"peer id is 0", func(c *Config) { c.Peers = []NodeID{0, 1} }},
		{"own id not in peers", func(c *Config) { c.Peers = []NodeID{2, 3} }},
		{"no heartbeat ticks", func(c *Config) { c.HeartbeatTicks = 0 }},
		{"election not longer than heartbeat", func(c *Config) { c.ElectionTicks = 1 }},
		{"no rand", func(c *Config) { c.Rand = nil }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			tc.change(&cfg)
			if _, err := NewNode(cfg); err == nil {
				t.Error("expected an error")
			}
		})
	}
}

func TestTickStartsElection(t *testing.T) {
	n := newTestNode(t)
	ticks := 0
	for n.role == Follower && ticks < 100 {
		ticks++
		out := n.Tick()
		if n.role == Follower && out.HardState != nil {
			t.Fatalf("tick %d: nothing changed but got state to save", ticks)
		}
		if n.role == Candidate {
			want := HardState{Term: 1, VotedFor: 1}
			if out.HardState == nil || *out.HardState != want {
				t.Errorf("state to save = %v, want %v", out.HardState, want)
			}
		}
	}
	if ticks < 10 || ticks > 19 {
		t.Errorf("election started after %d ticks, want 10 to 19", ticks)
	}
}

func TestCandidateTriesAgainInNewTerm(t *testing.T) {
	n := newTestNode(t)
	for range 2 * 19 {
		n.Tick()
	}
	if n.role != Candidate || n.state.Term < 2 {
		t.Errorf("role = %d, term = %d; want a candidate in term 2 or later", n.role, n.state.Term)
	}
}

func TestLeaderDoesNotStartElection(t *testing.T) {
	n := newTestNode(t)
	n.becomeLeader()
	for range 100 {
		n.Tick()
	}
	if n.role != Leader || n.state.Term != 0 {
		t.Errorf("role = %d, term = %d; want a leader still in term 0", n.role, n.state.Term)
	}
}

func TestStepTermRule(t *testing.T) {
	tests := []struct {
		name     string
		term     uint64
		wantRole Role
		want     HardState
		wantSave bool
	}{
		{"higher term makes it a follower", 6, Follower, HardState{Term: 6}, true},
		{"same term changes nothing", 5, Leader, HardState{Term: 5, VotedFor: 1}, false},
		{"lower term changes nothing", 4, Leader, HardState{Term: 5, VotedFor: 1}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t)
			n.role = Leader
			n.state = HardState{Term: 5, VotedFor: 1}
			out := n.Step(Message{Type: AppendRequest, From: 2, To: 1, Term: tc.term})
			if n.role != tc.wantRole || n.state != tc.want {
				t.Errorf("role = %d, state = %v; want %d, %v", n.role, n.state, tc.wantRole, tc.want)
			}
			if saved := out.HardState != nil; saved != tc.wantSave {
				t.Errorf("asked to save = %v, want %v", saved, tc.wantSave)
			}
		})
	}
}
