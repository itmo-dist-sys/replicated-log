package raft

import "fmt"

// Storage holds persistent state and the replicated log (in-memory; tests may wrap).
type Storage struct {
	state   PersistentState
	entries []*LogEntry // len = lastIndex+1; entries[0] unused
}

// NewStorage creates empty storage (term 0, empty log).
func NewStorage() *Storage {
	return &Storage{
		state:   PersistentState{CurrentTerm: 0, VotedFor: nil},
		entries: []*LogEntry{nil},
	}
}

// NewStorageWithState creates storage with initial persistent state and optional seeded log entries.
func NewStorageWithState(state PersistentState) *Storage {
	s := NewStorage()
	s.state = state
	return s
}

// ReadPersistentState returns current persistent state.
func (s *Storage) ReadPersistentState() PersistentState {
	return s.state
}

// WritePersistentState replaces persistent state.
func (s *Storage) WritePersistentState(st PersistentState) {
	s.state = st
}

// ReadLastLogId returns ID of last log entry or StartLogId if empty.
func (s *Storage) ReadLastLogId() LogId {
	if len(s.entries) <= 1 {
		return StartLogId
	}
	e := s.entries[len(s.entries)-1]
	if e == nil {
		return StartLogId
	}
	return e.ID
}

// ReadLog returns entry at index (1-based) or nil if missing.
func (s *Storage) ReadLog(index int) *LogEntry {
	if index < 1 || index >= len(s.entries) {
		return nil
	}
	return s.entries[index]
}

// AppendLogEntry appends entry, truncating conflicting suffix (index >= entry.ID.Index).
func (s *Storage) AppendLogEntry(entry LogEntry) {
	idx := entry.ID.Index
	if idx < 1 || idx > len(s.entries) {
		panic(fmt.Sprintf("raft: AppendLogEntry index %d out of range 1..%d", idx, len(s.entries)))
	}
	for s.LastIndex() >= idx {
		s.entries = s.entries[:len(s.entries)-1]
	}
	if idx != len(s.entries) {
		panic(fmt.Sprintf("raft: AppendLogEntry expected index %d == len %d", idx, len(s.entries)))
	}
	s.entries = append(s.entries, &entry)
}

// LastIndex returns last log index or 0 if empty.
func (s *Storage) LastIndex() int {
	return len(s.entries) - 1
}
