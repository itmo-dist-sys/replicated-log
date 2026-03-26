package rafttest

import "replicated-log/raft"

type MockStateMachine struct {
	env   *MockEnv
	inner *raft.StateMachine
}

func NewMockStateMachine(env *MockEnv) *MockStateMachine {
	return &MockStateMachine{env: env, inner: raft.NewStateMachine()}
}

func (m *MockStateMachine) Inner() *raft.StateMachine { return m.inner }

func (m *MockStateMachine) Apply(cmd raft.Command) raft.CommandResult {
	m.env.actions = append(m.env.actions, ActApply{Command: cmd})
	return m.inner.Apply(cmd)
}
