package raft

// NewRaftHandlers returns the RaftHandlers.
func NewRaftHandlers() RaftHandlers {
	return newHandlersImpl()
}
