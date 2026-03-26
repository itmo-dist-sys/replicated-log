package rafttest

import (
	"fmt"
	"math/rand"
	"testing"

	"replicated-log/raft"
)

func findOldLogID(storage *MockStorage, curTerm int) raft.LogId {
	for i := 1; i <= storage.Inner().LastIndex(); i++ {
		e := storage.Inner().ReadLog(i)
		if e != nil && e.ID.Term < curTerm {
			return e.ID
		}
	}
	return raft.StartLogId
}

func forEachParam(t *testing.T, fn func(t *testing.T, pid, n, term, log int)) {
	t.Helper()
	for _, tc := range []struct{ pid, n, term, log int }{
		{1, 3, 0, 0},
		{2, 3, 5, 2},
		{3, 5, 7, 9},
		{4, 7, 11, 15},
	} {
		t.Run(fmt.Sprintf("pid%d_n%d", tc.pid, tc.n), func(t *testing.T) {
			fn(t, tc.pid, tc.n, tc.term, tc.log)
		})
	}
}

func TestFollowerVotesSameLastLogID(t *testing.T) {
	forEachParam(t, func(t *testing.T, pid, n, term, log int) {
		r := rand.New(rand.NewSource(1))
		env := NewMockEnv(pid, n, nil, nil)
		storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: term, VotedFor: nil}, log)
		env.StorageVal = storage
		env.MachineVal = NewMockStateMachine(env)
		last := storage.ReadLastLogId()
		h := raft.NewRaftHandlers()
		h.Bootstrap(env)
		expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
		leaderID := (pid+r.Intn(n-1))%n + 1
		newTerm := term + r.Intn(3) + 1
		h.OnVoteRequest(env, leaderID, &raft.RequestVoteRpc{T: newTerm, LastLog: last})
		vf := leaderID
		expectActions(t, env,
			ActSend{Dest: leaderID, Msg: &raft.RequestVoteResult{T: newTerm, VoteGranted: true}},
			ActWritePersistent{State: raft.PersistentState{CurrentTerm: newTerm, VotedFor: &vf}},
			ActStartTimeout{Kind: raft.TimeoutElection},
		)
		h.OnVoteRequest(env, leaderID, &raft.RequestVoteRpc{T: newTerm, LastLog: last})
		expectActions(t, env,
			ActSend{Dest: leaderID, Msg: &raft.RequestVoteResult{T: newTerm, VoteGranted: true}},
		)
		expectActions(t, env)
	})
}

func TestFollowerVotesMoreUpToDateNewTermOldIndex(t *testing.T) {
	forEachParam(t, func(t *testing.T, pid, n, term, log int) {
		if term <= 1 || log == 0 {
			return
		}
		r := rand.New(rand.NewSource(1))
		env := NewMockEnv(pid, n, nil, nil)
		storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: term, VotedFor: nil}, log)
		env.StorageVal = storage
		env.MachineVal = NewMockStateMachine(env)
		h := raft.NewRaftHandlers()
		h.Bootstrap(env)
		expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
		oldIdx := findOldLogID(storage, term)
		if oldIdx == raft.StartLogId {
			return
		}
		oldIndex := oldIdx.Index
		candidateID := (pid+r.Intn(n-1))%n + 1
		newTerm := term + r.Intn(3) + 1
		oldLogID := raft.LogId{Index: oldIndex, Term: newTerm}
		h.OnVoteRequest(env, candidateID, &raft.RequestVoteRpc{T: newTerm, LastLog: oldLogID})
		vf := candidateID
		expectActions(t, env,
			ActWritePersistent{State: raft.PersistentState{CurrentTerm: newTerm, VotedFor: &vf}},
			ActSend{Dest: candidateID, Msg: &raft.RequestVoteResult{T: newTerm, VoteGranted: true}},
			ActStartTimeout{Kind: raft.TimeoutElection},
		)
		expectActions(t, env)
	})
}

func TestFollowerRefusesDifferentCandidate(t *testing.T) {
	forEachParam(t, func(t *testing.T, pid, n, term, log int) {
		r := rand.New(rand.NewSource(1))
		env := NewMockEnv(pid, n, nil, nil)
		storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: term, VotedFor: nil}, log)
		env.StorageVal = storage
		env.MachineVal = NewMockStateMachine(env)
		last := storage.ReadLastLogId()
		h := raft.NewRaftHandlers()
		h.Bootstrap(env)
		expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
		c1 := pid%n + 1
		c2 := c1%n + 1
		newTerm := term + r.Intn(3) + 1
		h.OnVoteRequest(env, c1, &raft.RequestVoteRpc{T: newTerm, LastLog: last})
		vf := c1
		expectActions(t, env,
			ActSend{Dest: c1, Msg: &raft.RequestVoteResult{T: newTerm, VoteGranted: true}},
			ActWritePersistent{State: raft.PersistentState{CurrentTerm: newTerm, VotedFor: &vf}},
			ActStartTimeout{Kind: raft.TimeoutElection},
		)
		h.OnVoteRequest(env, c2, &raft.RequestVoteRpc{T: newTerm, LastLog: last})
		expectActions(t, env,
			ActSend{Dest: c2, Msg: &raft.RequestVoteResult{T: newTerm, VoteGranted: false}},
		)
		expectActions(t, env)
	})
}
