package raft

// RaftHandlers is the API: implement these methods and pass your implementation to node.NewRaftNode.
// RPCs map to types in this package (RequestVote*, AppendEntry*, ClientCommand*).
type RaftHandlers interface {
	// Bootstrap runs once when the node starts (after the simulator has wired Send). Schedule the first election wait here.
	Bootstrap(host RaftHost)

	// OnLeaderFailure optional hook; typical implementations invoke it from OnElectionTimeout before starting an election.
	OnLeaderFailure(host RaftHost)

	// OnElectionTimeout is the election timer: as follower/candidate, treat as leader failure detection and start an election.
	OnElectionTimeout(host RaftHost)

	// OnLeaderHeartbeatTimeout fires only on the leader: send heartbeats / empty AppendEntry RPCs to followers.
	OnLeaderHeartbeatTimeout(host RaftHost)

	OnVoteRequest(host RaftHost, fromPeerID int, req *RequestVoteRpc)
	OnVoteResponse(host RaftHost, fromPeerID int, res *RequestVoteResult)

	// OnLogAppendRequest handles AppendEntries RPC from the leader (prev log + optional entry); reply with AppendEntryResult.
	OnLogAppendRequest(host RaftHost, fromPeerID int, req *AppendEntryRpc)
	// OnLogAppendResponse handles AppendEntries responses from followers (match nextIndex / commit).
	OnLogAppendResponse(host RaftHost, fromPeerID int, res *AppendEntryResult)

	OnClientCommand(host RaftHost, cmd Command)
	OnClientCommandRPC(host RaftHost, fromPeerID int, req *ClientCommandRpc)
	OnClientCommandResultMsg(host RaftHost, fromPeerID int, res *ClientCommandResult)
}
