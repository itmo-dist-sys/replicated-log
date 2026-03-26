package raft

// SendClientCommandToLeader sends ClientCommandRpc to the leader with the local current term.
// Use this from follower/candidate when ReplicateLog / client forwarding is needed.
func SendClientCommandToLeader(host RaftHost, leaderID int, cmd Command) {
	st := host.Storage().ReadPersistentState()
	host.Send(leaderID, &ClientCommandRpc{T: st.CurrentTerm, Command: cmd})
}

// CommitLogEntries applies commands for committed indices (lastApplied+1 .. commitIndex) to the state machine.
// Use on followers after updating commitIndex from leaderCommit; on leader inside commit advancement.
func CommitLogEntries(host RaftHost, lastApplied, newCommitIndex int) {
	sm := host.Machine()
	st := host.Storage()
	for i := lastApplied + 1; i <= newCommitIndex; i++ {
		e := st.ReadLog(i)
		if e == nil {
			continue
		}
		sm.Apply(e.Command)
	}
}
