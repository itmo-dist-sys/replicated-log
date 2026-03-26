package rafttest

import (
	"fmt"
	"math/rand"
	"testing"

	"replicated-log/raft"
)

func iPtr(i int) *int { return &i }

func expectActions(t *testing.T, env *MockEnv, want ...ProcessAction) {
	t.Helper()
	got := env.Actions()
	if len(got) != len(want) {
		t.Fatalf("len(actions)=%d want %d\ngot:\n%#v\nwant:\n%#v", len(got), len(want), got, want)
	}
	for i := range want {
		if !actionEqual(got[i], want[i]) {
			t.Fatalf("action[%d]: got %#v want %#v", i, got[i], want[i])
		}
	}
	env.actions = env.actions[:0]
}

func TestMockFollowerPingCurrentTerm(t *testing.T) {
	for _, tc := range []struct {
		pid        int
		n          int
		startTerm  int
		lastLogIdx int
	}{
		{
			pid:        1,
			n:          3,
			startTerm:  0,
			lastLogIdx: 0,
		},
		{
			pid:        2,
			n:          3,
			startTerm:  5,
			lastLogIdx: 2,
		},
		{
			pid:        3,
			n:          5,
			startTerm:  7,
			lastLogIdx: 9,
		},
		{
			pid:        4,
			n:          7,
			startTerm:  11,
			lastLogIdx: 15,
		},
	} {
		t.Run(fmt.Sprintf("%d_%d", tc.pid, tc.n), func(t *testing.T) {
			r := rand.New(rand.NewSource(1))
			env := NewMockEnv(tc.pid, tc.n, nil, nil)
			st := raft.PersistentState{CurrentTerm: tc.startTerm, VotedFor: nil}
			storage := NewMockStorage(env, r, st, tc.lastLogIdx)
			env.StorageVal = storage
			env.MachineVal = NewMockStateMachine(env)
			term := storage.ReadPersistentState().CurrentTerm
			last := storage.ReadLastLogId()
			h := raft.NewRaftHandlers()
			h.Bootstrap(env)
			expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
			leaderID := (tc.pid+r.Intn(tc.n-1))%tc.n + 1
			h.OnLogAppendRequest(env, leaderID, &raft.AppendEntryRpc{T: term, PrevLog: last, LeaderCommit: 0, Entry: nil})
			expectActions(t, env,
				ActSend{Dest: leaderID, Msg: &raft.AppendEntryResult{T: term, LastIndex: iPtr(last.Index)}},
				ActStartTimeout{Kind: raft.TimeoutElection},
			)
			expectActions(t, env)
		})
	}
}

func TestMockFollowerPingNewTerm(t *testing.T) {
	for _, tc := range []struct {
		pid        int
		n          int
		startTerm  int
		lastLogIdx int
	}{
		{
			pid:        1,
			n:          3,
			startTerm:  0,
			lastLogIdx: 0,
		},
		{
			pid:        2,
			n:          3,
			startTerm:  5,
			lastLogIdx: 2,
		},
		{
			pid:        3,
			n:          5,
			startTerm:  7,
			lastLogIdx: 9,
		},
		{
			pid:        4,
			n:          7,
			startTerm:  11,
			lastLogIdx: 15,
		},
	} {
		t.Run(fmt.Sprint(tc.pid), func(t *testing.T) {
			r := rand.New(rand.NewSource(1))
			env := NewMockEnv(tc.pid, tc.n, nil, nil)
			storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: tc.startTerm, VotedFor: nil}, tc.lastLogIdx)
			env.StorageVal = storage
			env.MachineVal = NewMockStateMachine(env)
			term := storage.ReadPersistentState().CurrentTerm
			last := storage.ReadLastLogId()
			h := raft.NewRaftHandlers()
			h.Bootstrap(env)
			expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
			leaderID := (tc.pid+r.Intn(tc.n-1))%tc.n + 1
			newTerm := term + r.Intn(3) + 1
			h.OnLogAppendRequest(env, leaderID, &raft.AppendEntryRpc{T: newTerm, PrevLog: last, LeaderCommit: 0, Entry: nil})
			expectActions(t, env,
				ActSend{Dest: leaderID, Msg: &raft.AppendEntryResult{T: newTerm, LastIndex: iPtr(last.Index)}},
				ActWritePersistent{State: raft.PersistentState{CurrentTerm: newTerm, VotedFor: nil}},
				ActStartTimeout{Kind: raft.TimeoutElection},
			)
			expectActions(t, env)
		})
	}
}

func TestMockStorageSeedMatchesLastIndex(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	env := NewMockEnv(1, 3, nil, nil)
	s := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: 5, VotedFor: nil}, 2)
	if s.Inner().LastIndex() != 2 {
		t.Fatalf("last index %d", s.Inner().LastIndex())
	}
}
