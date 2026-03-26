package raft

import "maps"

// StateMachine is a deterministic KV map applied only to committed commands.
type StateMachine struct {
	m map[string]string
}

// NewStateMachine creates an empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{m: make(map[string]string)}
}

// Apply executes one command and returns the result (old value for key).
func (sm *StateMachine) Apply(cmd Command) CommandResult {
	old, ok := sm.m[cmd.Key]
	var oldPtr *string
	if ok {
		oldCopy := old
		oldPtr = &oldCopy
	}
	sm.m[cmd.Key] = cmd.Value
	return CommandResult{CommandID: cmd.CommandID, Key: cmd.Key, OldValue: oldPtr}
}

// Equals compares key sets and values.
func (sm *StateMachine) Equals(o *StateMachine) bool {
	if sm == nil || o == nil {
		return sm == o
	}
	return maps.Equal(sm.m, o.m)
}
