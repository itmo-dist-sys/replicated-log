package rafttest

import (
	"reflect"

	"replicated-log/raft"
)

func intPtrEq(a, b *int) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func persistentStateEq(a, b raft.PersistentState) bool {
	return a.CurrentTerm == b.CurrentTerm && intPtrEq(a.VotedFor, b.VotedFor)
}

func commandEq(a, b raft.Command) bool {
	return a == b
}

func commandResultEq(a, b raft.CommandResult) bool {
	if a.CommandID != b.CommandID || a.Key != b.Key {
		return false
	}
	if (a.OldValue == nil) != (b.OldValue == nil) {
		return false
	}
	if a.OldValue != nil && b.OldValue != nil && *a.OldValue != *b.OldValue {
		return false
	}
	return true
}

func logEntryEq(a, b raft.LogEntry) bool {
	return a.ID == b.ID && commandEq(a.Command, b.Command)
}

func messageEqual(a, b raft.Message) bool {
	if reflect.TypeOf(a) != reflect.TypeOf(b) {
		return false
	}
	switch am := a.(type) {
	case *raft.AppendEntryRpc:
		bm := b.(*raft.AppendEntryRpc)
		if am.T != bm.T || am.LeaderCommit != bm.LeaderCommit || am.PrevLog != bm.PrevLog {
			return false
		}
		if (am.Entry == nil) != (bm.Entry == nil) {
			return false
		}
		if am.Entry != nil && bm.Entry != nil {
			return logEntryEq(*am.Entry, *bm.Entry)
		}
		return true
	case *raft.AppendEntryResult:
		bm := b.(*raft.AppendEntryResult)
		return am.T == bm.T && intPtrEq(am.LastIndex, bm.LastIndex)
	case *raft.RequestVoteRpc:
		bm := b.(*raft.RequestVoteRpc)
		return am.T == bm.T && am.LastLog == bm.LastLog
	case *raft.RequestVoteResult:
		bm := b.(*raft.RequestVoteResult)
		return am.T == bm.T && am.VoteGranted == bm.VoteGranted
	case *raft.ClientCommandRpc:
		bm := b.(*raft.ClientCommandRpc)
		return am.T == bm.T && commandEq(am.Command, bm.Command)
	case *raft.ClientCommandResult:
		bm := b.(*raft.ClientCommandResult)
		return am.T == bm.T && commandResultEq(am.Result, bm.Result)
	default:
		return false
	}
}

func actionEqual(a, b ProcessAction) bool {
	switch am := a.(type) {
	case ActSend:
		bm, ok := b.(ActSend)
		if !ok || am.Dest != bm.Dest {
			return false
		}
		return messageEqual(am.Msg, bm.Msg)
	case ActResult:
		bm, ok := b.(ActResult)
		return ok && commandResultEq(am.Result, bm.Result)
	case ActAppendLog:
		bm, ok := b.(ActAppendLog)
		return ok && logEntryEq(am.Entry, bm.Entry)
	case ActApply:
		bm, ok := b.(ActApply)
		return ok && commandEq(am.Command, bm.Command)
	case ActWritePersistent:
		bm, ok := b.(ActWritePersistent)
		return ok && persistentStateEq(am.State, bm.State)
	case ActStartTimeout:
		bm, ok := b.(ActStartTimeout)
		return ok && am.Kind == bm.Kind
	default:
		return false
	}
}
