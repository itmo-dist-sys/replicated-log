package rafttest

import (
	"fmt"
	"math/rand"
	"testing"

	"replicated-log/raft"
)

func TestFollowerRefusesStaleVote(t *testing.T) {
	forEachParam(t, func(t *testing.T, pid, n, term, log int) {
		if term == 0 {
			return
		}
		r := rand.New(rand.NewSource(1))
		env := NewMockEnv(pid, n, nil, nil)
		storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: term, VotedFor: nil}, log)
		env.StorageVal = storage
		env.MachineVal = NewMockStateMachine(env)
		last := storage.ReadLastLogId()
		h := raft.NewRaftHandlers()
		h.Bootstrap(env)
		expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
		cid := (pid+r.Intn(n-1))%n + 1
		oldTerm := r.Intn(term)
		h.OnVoteRequest(env, cid, &raft.RequestVoteRpc{T: oldTerm, LastLog: last})
		expectActions(t, env,
			ActSend{Dest: cid, Msg: &raft.RequestVoteResult{T: term, VoteGranted: false}},
		)
		expectActions(t, env)
	})
}

func TestFollowerAppendsMatchingEntries(t *testing.T) {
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
		leader := (pid+r.Intn(n-1))%n + 1
		newTerm := term + r.Intn(3) + 1
		entry1 := nextLogEntry(r, last.Index+1, newTerm, env)
		h.OnLogAppendRequest(env, leader, &raft.AppendEntryRpc{T: newTerm, PrevLog: last, LeaderCommit: 0, Entry: &entry1})
		li1 := entry1.ID.Index
		expectActions(t, env,
			ActSend{Dest: leader, Msg: &raft.AppendEntryResult{T: newTerm, LastIndex: &li1}},
			ActWritePersistent{State: raft.PersistentState{CurrentTerm: newTerm, VotedFor: nil}},
			ActAppendLog{Entry: entry1},
			ActStartTimeout{Kind: raft.TimeoutElection},
		)
		last = storage.ReadLastLogId()
		entry2 := nextLogEntry(r, last.Index+1, newTerm, env)
		h.OnLogAppendRequest(env, leader, &raft.AppendEntryRpc{T: newTerm, PrevLog: entry1.ID, LeaderCommit: 0, Entry: &entry2})
		li2 := entry2.ID.Index
		expectActions(t, env,
			ActSend{Dest: leader, Msg: &raft.AppendEntryResult{T: newTerm, LastIndex: &li2}},
			ActAppendLog{Entry: entry2},
			ActStartTimeout{Kind: raft.TimeoutElection},
		)
		expectActions(t, env)
	})
}

func TestFollowerCommitsOnLeaderCommit(t *testing.T) {
	forEachParam(t, func(t *testing.T, pid, n, term, log int) {
		if log == 0 {
			return
		}
		r := rand.New(rand.NewSource(1))
		env := NewMockEnv(pid, n, nil, nil)
		storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: term, VotedFor: nil}, log)
		env.StorageVal = storage
		env.MachineVal = NewMockStateMachine(env)
		last := storage.ReadLastLogId()
		h := raft.NewRaftHandlers()
		h.Bootstrap(env)
		expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
		leader := (pid+r.Intn(n-1))%n + 1
		li := last.Index
		h.OnLogAppendRequest(env, leader, &raft.AppendEntryRpc{T: term, PrevLog: last, LeaderCommit: li, Entry: nil})
		var acts []ProcessAction
		for i := 1; i <= li; i++ {
			e := storage.Inner().ReadLog(i)
			acts = append(acts, ActApply{Command: e.Command})
		}
		acts = append(acts,
			ActSend{Dest: leader, Msg: &raft.AppendEntryResult{T: term, LastIndex: &li}},
			ActStartTimeout{Kind: raft.TimeoutElection},
		)
		expectActions(t, env, acts...)
		expectActions(t, env)
	})
}

func TestCandidateBecomesLeader(t *testing.T) {
	pid, n, term, log := 1, 5, 0, 0
	r := rand.New(rand.NewSource(1))
	env := NewMockEnv(pid, n, nil, nil)
	storage := NewMockStorage(env, r, raft.PersistentState{CurrentTerm: term, VotedFor: nil}, log)
	env.StorageVal = storage
	env.MachineVal = NewMockStateMachine(env)
	h := raft.NewRaftHandlers()
	h.Bootstrap(env)
	expectActions(t, env, ActStartTimeout{Kind: raft.TimeoutElection})
	h.OnElectionTimeout(env)
	vf := pid
	next := term + 1
	last := storage.ReadLastLogId()
	var act []ProcessAction
	for i := 1; i <= n; i++ {
		if i == pid {
			continue
		}
		act = append(act, ActSend{Dest: i, Msg: &raft.RequestVoteRpc{T: next, LastLog: last}})
	}
	act = append(act,
		ActWritePersistent{State: raft.PersistentState{CurrentTerm: next, VotedFor: &vf}},
		ActStartTimeout{Kind: raft.TimeoutElection},
	)
	expectActions(t, env, act...)
	others := make([]int, 0)
	for i := 1; i <= n; i++ {
		if i != pid {
			others = append(others, i)
		}
	}
	shuf := append([]int(nil), others...)
	for i := range shuf {
		j := r.Intn(i + 1)
		shuf[i], shuf[j] = shuf[j], shuf[i]
	}
	taken := shuf[:n/2]
	for _, id := range taken {
		expectActions(t, env)
		h.OnVoteResponse(env, id, &raft.RequestVoteResult{T: next, VoteGranted: true})
	}
	last = storage.ReadLastLogId()
	var hb []ProcessAction
	for i := 1; i <= n; i++ {
		if i == pid {
			continue
		}
		hb = append(hb, ActSend{Dest: i, Msg: &raft.AppendEntryRpc{T: next, PrevLog: last, LeaderCommit: 0, Entry: nil}})
	}
	hb = append(hb, ActStartTimeout{Kind: raft.TimeoutLeaderHeartbeat})
	expectActions(t, env, hb...)
	expectActions(t, env)
	_ = fmt.Sprint(t.Name())
}
