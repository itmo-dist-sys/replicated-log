package rafttest

import (
	"slices"

	"replicated-log/raft"
)

// MockEnv implements raft.RaftHost and records ProcessActions for isolated algorithm tests.
type MockEnv struct {
	ProcessIDVal  int
	NProcessesVal int
	StorageVal    *MockStorage
	MachineVal    *MockStateMachine

	actions []ProcessAction
}

func NewMockEnv(pid, n int, storage *MockStorage, machine *MockStateMachine) *MockEnv {
	return &MockEnv{
		ProcessIDVal:  pid,
		NProcessesVal: n,
		StorageVal:    storage,
		MachineVal:    machine,
	}
}

func (m *MockEnv) ProcessID() int                { return m.ProcessIDVal }
func (m *MockEnv) NProcesses() int               { return m.NProcessesVal }
func (m *MockEnv) Storage() raft.StorageOps      { return m.StorageVal }
func (m *MockEnv) Machine() raft.StateMachineOps { return m.MachineVal }

func (m *MockEnv) Send(destID int, msg raft.Message) {
	m.actions = append(m.actions, ActSend{Dest: destID, Msg: msg})
}

func (m *MockEnv) StartTimeout(kind raft.TimeoutKind) {
	m.actions = slices.DeleteFunc(m.actions, func(a ProcessAction) bool {
		_, ok := a.(ActStartTimeout)
		return ok
	})
	m.actions = append(m.actions, ActStartTimeout{Kind: kind})
}

func (m *MockEnv) OnClientCommandResult(result raft.CommandResult) {
	m.actions = append(m.actions, ActResult{Result: result})
}

func (m *MockEnv) Actions() []ProcessAction {
	return m.actions
}

func (m *MockEnv) removeWrites() {
	m.actions = slices.DeleteFunc(m.actions, func(a ProcessAction) bool {
		_, ok := a.(ActWritePersistent)
		return ok
	})
}
