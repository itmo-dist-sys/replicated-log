package raft

// StateMachineOps applies committed commands (implemented by *StateMachine and test mocks).
type StateMachineOps interface {
	Apply(Command) CommandResult
}

var _ StateMachineOps = (*StateMachine)(nil)
