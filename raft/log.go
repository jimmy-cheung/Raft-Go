// Log management implementation

package raft

import (
	"encoding/binary"
	"errors"
	"sort"
)

// ============================================================
// RaftLog
// ============================================================

type RaftLog struct {
	storage   Storage
	raft      *Raft
	
	// Unstable entries (not yet persisted)
	unstable  unstable
	
	// Persisted state
	committed Index
	applied   Index
}

type unstable struct {
	entries []Entry
	snapshot *Snapshot
	offset   Index // First index in unstable entries
}

// NewRaftLog creates a new RaftLog
func NewRaftLog(storage Storage, raft *Raft) *RaftLog {
	return &RaftLog{
		storage: storage,
		raft:    raft,
		unstable: unstable{
			offset: 1,
		},
	}
}

// ============================================================
// Basic operations
// ============================================================

func (l *RaftLog) lastIndex() Index {
	if len(l.unstable.entries) > 0 {
		return l.unstable.offset + Index(len(l.unstable.entries)) - 1
	}
	idx, _ := l.storage.LastIndex()
	return idx
}

func (l *RaftLog) firstIndex() Index {
	if l.unstable.snapshot != nil {
		return l.unstable.snapshot.Metadata.Index + 1
	}
	idx, _ := l.storage.FirstIndex()
	return idx
}

func (l *RaftLog) term(i Index) (Term, error) {
	if i < l.firstIndex() {
		return 0, ErrUnavailable
	}
	
	if i >= l.unstable.offset && i < l.unstable.offset+Index(len(l.unstable.entries)) {
		return l.unstable.entries[i-l.unstable.offset].Term, nil
	}
	
	return l.storage.Term(i)
}

func (l *RaftLog) entry(i Index) (Entry, error) {
	if i < l.firstIndex() {
		return Entry{}, ErrUnavailable
	}
	
	if i >= l.unstable.offset && i < l.unstable.offset+Index(len(l.unstable.entries)) {
		return l.unstable.entries[i-l.unstable.offset], nil
	}
	
	entries, err := l.storage.Entries(i, i+1, 0)
	if err != nil {
		return Entry{}, err
	}
	if len(entries) == 0 {
		return Entry{}, ErrUnavailable
	}
	return entries[0], nil
}

// ============================================================
// Slice / range operations
// ============================================================

func (l *RaftLog) slice(lo, hi Index, maxSize uint64) []Entry {
	if lo < l.firstIndex() {
		lo = l.firstIndex()
	}
	if hi > l.lastIndex()+1 {
		hi = l.lastIndex() + 1
	}
	if lo >= hi {
		return nil
	}
	
	var result []Entry
	
	// From unstable
	if lo < l.unstable.offset+Index(len(l.unstable.entries)) {
		start := lo
		if start < l.unstable.offset {
			start = l.unstable.offset
		}
		end := hi
		if end > l.unstable.offset+Index(len(l.unstable.entries)) {
			end = l.unstable.offset + Index(len(l.unstable.entries))
		}
		
		for i := start; i < end; i++ {
			result = append(result, l.unstable.entries[i-l.unstable.offset])
		}
	}
	
	// From storage
	if hi > l.unstable.offset+Index(len(l.unstable.entries)) {
		storageLo := max(lo, l.unstable.offset+Index(len(l.unstable.entries)))
		entries, err := l.storage.Entries(storageLo, hi, maxSize)
		if err == nil {
			result = append(result, entries...)
		}
	}
	
	// Truncate to maxSize
	var size uint64
	final := result[:0]
	for _, e := range result {
		entrySize := uint64(len(e.Data)) + 32 // approximate
		if size+entrySize > maxSize && maxSize > 0 && len(final) > 0 {
			break
		}
		final = append(final, e)
		size += entrySize
	}
	
	return final
}

// ============================================================
// Append entries
// ============================================================

func (l *RaftLog) append(entries []Entry) {
	if len(entries) == 0 {
		return
	}
	
	// If we have unstable entries that conflict, truncate
	firstNew := entries[0].Index
	if firstNew < l.unstable.offset {
		// New entries start before unstable - truncate everything
		l.unstable.entries = nil
		l.unstable.offset = firstNew
	} else if firstNew <= l.lastIndex() {
		// Truncate conflicting entries
		truncateFrom := firstNew - l.unstable.offset
		if truncateFrom < 0 {
			truncateFrom = 0
		}
		if truncateFrom < Index(len(l.unstable.entries)) {
			l.unstable.entries = l.unstable.entries[:truncateFrom]
		}
	}
	
	// Append new entries
	l.unstable.entries = append(l.unstable.entries, entries...)
	
	// Persist to storage
	l.persistToStorage()
}

func (l *RaftLog) persistToStorage() {
	if len(l.unstable.entries) == 0 {
		return
	}
	
	// Write unstable entries to storage
	// In practice, we'd batch this and only write up to committed
	l.storage.Append(l.unstable.entries)
}

// ============================================================
// Snapshot operations
// ============================================================

func (l *RaftLog) restore(snap Snapshot) {
	l.unstable.snapshot = &snap
	l.unstable.entries = nil
	l.unstable.offset = snap.Metadata.Index + 1
	l.committed = snap.Metadata.Index
	l.applied = snap.Metadata.Index
}

func (l *RaftLog) maybeCompact() {
	if l.committed - l.firstIndex() > 10000 { // Configurable
		// Could trigger snapshot here
	}
}

// ============================================================
// Commit / Apply
// ============================================================

func (l *RaftLog) commitTo(to Index) {
	if to > l.committed {
		l.committed = to
	}
}

func (l *RaftLog) applyTo(to Index) {
	if to > l.applied {
		l.applied = to
	}
}

// ============================================================
// Stability (mark entries as persisted)
// ============================================================

func (l *RaftLog) stableTo(i Index, t Term) {
	if i < l.unstable.offset {
		return
	}
	
	if i >= l.unstable.offset+Index(len(l.unstable.entries)) {
		return
	}
	
	// Verify term matches
	idx := i - l.unstable.offset
	if l.unstable.entries[idx].Term != t {
		return
	}
	
	// Move entries before i to storage (they're already persisted)
	// In practice, we'd call storage.Compact()
}

// ============================================================
// Errors
// ============================================================

var ErrUnavailable = errors.New("entry unavailable")

// ============================================================
// Utility
// ============================================================

func min(a, b Index) Index {
	if a < b { return a }
	return b
}

func max(a, b Index) Index {
	if a > b { return a }
	return b
}