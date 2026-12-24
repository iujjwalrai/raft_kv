package raft

import (
	"slices"
	"testing"
)

// newTestFollower returns node 1 in term 3, with entries of the given terms.
func newTestFollower(t *testing.T, terms ...uint64) *Node {
	t.Helper()
	n := newTestNode(t)
	n.state.Term = 3
	n.log = logWithTerms(terms...)
	return n
}

// appendFrom2 is a request from node 2, the leader of term 3. The new entries
// follow the entry at index and have the given terms.
func appendFrom2(index, term uint64, newTerms ...uint64) Message {
	m := Message{Type: AppendRequest, From: 2, To: 1, Term: 3, LogIndex: index, LogTerm: term}
	for i, newTerm := range newTerms {
		m.Entries = append(m.Entries, Entry{Index: index + uint64(i) + 1, Term: newTerm})
	}
	return m
}

func TestFollowerAppend(t *testing.T) {
	// The follower starts with entries from terms 1, 1, 2.
	tests := []struct {
		name       string
		in         Message
		wantReject bool
		wantIndex  uint64 // LogIndex in the reply
		wantLog    []uint64
		wantSaved  int // how many entries the caller must save
	}{
		{"new entries are stored", appendFrom2(3, 2, 3, 3), false, 5, []uint64{1, 1, 2, 3, 3}, 2},
		{"heartbeat stores nothing", appendFrom2(3, 2), false, 3, []uint64{1, 1, 2}, 0},
		{"duplicate is accepted but not saved again", appendFrom2(1, 1, 1, 2), false, 3, []uint64{1, 1, 2}, 0},
		{"only the new part is saved", appendFrom2(2, 1, 2, 3), false, 4, []uint64{1, 1, 2, 3}, 1},
		{"conflict is replaced", appendFrom2(2, 1, 3), false, 3, []uint64{1, 1, 3}, 1},
		{"missing entries are refused", appendFrom2(7, 3, 3), true, 3, []uint64{1, 1, 2}, 0},
		{"different term before is refused", appendFrom2(3, 3, 3), true, 2, []uint64{1, 1, 2}, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestFollower(t, 1, 1, 2)
			out := n.Step(tc.in)
			if len(out.Messages) != 1 {
				t.Fatalf("sent %d messages, want 1", len(out.Messages))
			}
			m := out.Messages[0]
			if m.Type != AppendResponse || m.To != 2 || m.Reject != tc.wantReject || m.LogIndex != tc.wantIndex {
				t.Errorf("reply = %+v, want reject %v with index %d", m, tc.wantReject, tc.wantIndex)
			}
			if got := termsOf(n.log); !slices.Equal(got, tc.wantLog) {
				t.Errorf("log terms = %v, want %v", got, tc.wantLog)
			}
			if len(out.Entries) != tc.wantSaved {
				t.Errorf("entries to save = %v, want %d", out.Entries, tc.wantSaved)
			}
			if out := n.Tick(); len(out.Entries) != 0 {
				t.Error("the same entries were handed over twice")
			}
		})
	}
}

func TestFollowerCommit(t *testing.T) {
	tests := []struct {
		name   string
		in     Message
		commit uint64
		want   uint64
	}{
		{"commits what the leader committed", appendFrom2(3, 2), 2, 2},
		{"new entry can be committed at once", appendFrom2(3, 2, 3), 4, 4},
		{"leader is ahead of what it sent", appendFrom2(3, 2), 9, 3},
		{"entries not checked yet are not committed", appendFrom2(1, 1), 3, 1},
		{"refused request commits nothing", appendFrom2(3, 3), 3, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestFollower(t, 1, 1, 2)
			tc.in.Commit = tc.commit
			out := n.Step(tc.in)
			if n.log.committed != tc.want || uint64(len(out.Committed)) != tc.want {
				t.Errorf("committed = %d, to apply = %v; want %d", n.log.committed, out.Committed, tc.want)
			}
		})
	}
}

func TestCommittedEntriesAreHandedOverOnce(t *testing.T) {
	n := newTestFollower(t, 1, 1, 2)
	var got []uint64
	for _, commit := range []uint64{1, 1, 3} {
		m := appendFrom2(3, 2)
		m.Commit = commit
		for _, e := range n.Step(m).Committed {
			got = append(got, e.Index)
		}
	}
	if want := []uint64{1, 2, 3}; !slices.Equal(got, want) {
		t.Errorf("applied indexes = %v, want %v", got, want)
	}
}
