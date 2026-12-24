package raft

import (
	"fmt"
	"slices"
)

// raftLog is one node's copy of the replicated log, held in memory.
type raftLog struct {
	// entries[0] is a dummy that marks where the log starts. Real entries
	// follow it with no gaps, so an entry's place in the slice is easy to find.
	entries   []Entry
	committed uint64 // highest index known to be safe on a majority
}

func newLog() *raftLog {
	return &raftLog{entries: []Entry{{Index: 0, Term: 0}}}
}

// lastIndex returns the index of the newest entry, or 0 if the log is empty.
func (l *raftLog) lastIndex() uint64 {
	return l.entries[len(l.entries)-1].Index
}

// lastTerm returns the term of the newest entry, or 0 if the log is empty.
func (l *raftLog) lastTerm() uint64 {
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index i. ok is false if the log does
// not have that index.
func (l *raftLog) term(i uint64) (term uint64, ok bool) {
	first := l.entries[0].Index
	if i < first || i > l.lastIndex() {
		return 0, false
	}
	return l.entries[i-first].Term, true
}

// add puts entries at the end of the log. They must continue from lastIndex.
func (l *raftLog) add(entries ...Entry) {
	for _, e := range entries {
		if e.Index != l.lastIndex()+1 {
			panic(fmt.Sprintf("raft: adding entry %d after %d", e.Index, l.lastIndex()))
		}
		l.entries = append(l.entries, e)
	}
}

// merge stores entries sent by the leader. Entries we already have are left
// alone. At the first conflict, our entry and all after it are replaced. It
// returns the entries that were newly stored.
func (l *raftLog) merge(entries []Entry) []Entry {
	for i, e := range entries {
		if t, ok := l.term(e.Index); ok && t == e.Term {
			continue
		}
		if e.Index <= l.lastIndex() {
			l.removeFrom(e.Index)
		}
		l.add(entries[i:]...)
		return entries[i:]
	}
	return nil
}

// removeFrom deletes the entry at index i and everything after it.
func (l *raftLog) removeFrom(i uint64) {
	if i <= l.committed {
		panic(fmt.Sprintf("raft: removing committed entry %d", i))
	}
	l.entries = l.entries[:i-l.entries[0].Index]
}

// entriesFrom returns a copy of the entries from index i to the end. It is a
// copy so that later changes to the log cannot alter a message already sent.
func (l *raftLog) entriesFrom(i uint64) []Entry {
	first := l.entries[0].Index
	if i <= first || i > l.lastIndex() {
		return nil
	}
	return slices.Clone(l.entries[i-first:])
}

// commitTo marks everything up to index i as committed. It never goes back.
func (l *raftLog) commitTo(i uint64) {
	if i > l.lastIndex() {
		panic(fmt.Sprintf("raft: committing %d but last entry is %d", i, l.lastIndex()))
	}
	l.committed = max(l.committed, i)
}
