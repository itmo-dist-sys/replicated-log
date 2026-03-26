package raft

// RaftHost is the framework-facing side of a node: network, durable log, state machine,
// timers and client result callbacks. Tests use rafttest.MockEnv; Hive integration lives in package node.
//
// Implement RaftHandlers: each method receives a RaftHost — there is no separate injectable environment type.
type RaftHost interface {
	ProcessID() int
	NProcesses() int
	Send(destID int, msg Message)
	StartTimeout(kind TimeoutKind)
	OnClientCommandResult(result CommandResult)
	Storage() StorageOps
	Machine() StateMachineOps
}
