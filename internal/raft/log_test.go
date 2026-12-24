package raft

import (
	"slices"
	"testing"
)

// logWithTerms builds a log whose entries 1, 2, 3... have the given terms.
func logWithTerms(terms ...uint64) *raftLog {
	l := newLog()
	for i, term := range terms {
		l.add(Entry{Index: uint64(i) + 1, Term: term})
	}
	return l
}

// termsOf lists the terms of the real entries, leaving out the dummy.
func termsOf(l *raftLog) []uint64 {
	var terms []uint64
	for _, e := range l.entries[1:] {
		terms = append(terms, e.Term)
	}
	return terms
}

func mustPanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("expected a panic")
		}
	}()
	f()
}

func TestLogTerm(t *testing.T) {
	l := logWithTerms(1, 1, 2)
	tests := []struct {
		index  uint64
		want   uint64
		wantOK bool
	}{
		{0, 0, true}, // the dummy
		{1, 1, true},
		{3, 2, true},
		{4, 0, false}, // past the end
	}
	for _, tc := range tests {
		got, ok := l.term(tc.index)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("term(%d) = %d, %v; want %d, %v", tc.index, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestLogMerge(t *testing.T) {
	tests := []struct {
		name string
		in   []Entry
		want []uint64
	}{
		{"heartbeat changes nothing", nil, []uint64{1, 1, 1}},
		{"new entry is added", []Entry{{Index: 4, Term: 2}}, []uint64{1, 1, 1, 2}},
		{"conflict replaces the rest", []Entry{{Index: 2, Term: 2}}, []uint64{1, 2}},
		{"late duplicate removes nothing", []Entry{{Index: 1, Term: 1}}, []uint64{1, 1, 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := logWithTerms(1, 1, 1)
			l.merge(tc.in)
			if got := termsOf(l); !slices.Equal(got, tc.want) {
				t.Errorf("terms = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLogCommit(t *testing.T) {
	l := logWithTerms(1, 1, 1)
	l.commitTo(2)
	l.commitTo(1)
	if l.committed != 2 {
		t.Errorf("committed = %d, want 2", l.committed)
	}
	mustPanic(t, func() { l.commitTo(4) })
	mustPanic(t, func() { l.merge([]Entry{{Index: 2, Term: 2}}) })
}

func TestLogAddRejectsGap(t *testing.T) {
	mustPanic(t, func() { logWithTerms(1).add(Entry{Index: 3, Term: 1}) })
}

func TestLogEntriesFromIsACopy(t *testing.T) {
	l := logWithTerms(1, 1)
	sent := l.entriesFrom(2)
	l.merge([]Entry{{Index: 2, Term: 5}})
	if len(sent) != 1 || sent[0].Term != 1 {
		t.Errorf("sent = %v, want one entry from term 1", sent)
	}
	if got := l.entriesFrom(3); got != nil {
		t.Errorf("entriesFrom(3) = %v, want nil", got)
	}
}
