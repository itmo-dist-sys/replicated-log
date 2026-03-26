package rafttest

import (
	"fmt"
	"math/rand"

	"replicated-log/raft"
)

// MockStorage wraps raft.Storage and records appends & persistent writes.
type MockStorage struct {
	env   *MockEnv
	rnd   *rand.Rand
	inner *raft.Storage
}

func NewMockStorage(env *MockEnv, rnd *rand.Rand, st raft.PersistentState, lastLogIndex int) *MockStorage {
	m := &MockStorage{env: env, rnd: rnd, inner: raft.NewStorageWithState(st)}
	term := 1
	for index := 1; index <= lastLogIndex; index++ {
		hi := st.CurrentTerm
		if hi < term {
			hi = term
		}
		term = rnd.Intn(hi-term+1) + term
		m.inner.AppendLogEntry(nextLogEntry(rnd, index, term, env))
	}
	return m
}

func (m *MockStorage) Inner() *raft.Storage { return m.inner }

func (m *MockStorage) ReadPersistentState() raft.PersistentState {
	return m.inner.ReadPersistentState()
}

func (m *MockStorage) WritePersistentState(s raft.PersistentState) {
	if persistentStateEq(m.inner.ReadPersistentState(), s) {
		return
	}
	m.env.removeWrites()
	m.inner.WritePersistentState(s)
	m.env.actions = append(m.env.actions, ActWritePersistent{State: s})
}

func (m *MockStorage) ReadLastLogId() raft.LogId {
	return m.inner.ReadLastLogId()
}

func (m *MockStorage) ReadLog(index int) *raft.LogEntry {
	return m.inner.ReadLog(index)
}

func (m *MockStorage) AppendLogEntry(e raft.LogEntry) {
	m.inner.AppendLogEntry(e)
	m.env.actions = append(m.env.actions, ActAppendLog{Entry: e})
}

func (m *MockStorage) String() string {
	var b string
	for i := 1; i <= m.inner.LastIndex(); i++ {
		if i > 1 {
			b += "\n"
		}
		e := m.inner.ReadLog(i)
		if e == nil {
			b += "<nil>"
		} else {
			b += fmt.Sprintf("%+v", *e)
		}
	}
	return b
}
