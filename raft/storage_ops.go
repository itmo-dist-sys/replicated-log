package raft

// StorageOps abstracts log + persistent state (implemented by *Storage and test mocks).
type StorageOps interface {
	ReadPersistentState() PersistentState
	WritePersistentState(PersistentState)
	ReadLastLogId() LogId
	ReadLog(index int) *LogEntry
	AppendLogEntry(LogEntry)
}

var _ StorageOps = (*Storage)(nil)
