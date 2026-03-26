package raft

type handlers struct {
	// Your fields here
}

func newHandlersImpl() RaftHandlers {
	return &handlers{}
}

func (s *handlers) Bootstrap(host RaftHost) {
	panic("Not implemented")
	host.StartTimeout(TimeoutElection)
}

func (s *handlers) OnLeaderFailure(host RaftHost) {
	panic("Not implemented")
}

func (s *handlers) OnElectionTimeout(host RaftHost) {
	panic("Not implemented")
}

func (s *handlers) OnLeaderHeartbeatTimeout(host RaftHost) {
	panic("Not implemented")
}

func (s *handlers) OnVoteRequest(host RaftHost, fromPeerID int, req *RequestVoteRpc) {
	panic("Not implemented")
}

func (s *handlers) OnVoteResponse(host RaftHost, fromPeerID int, res *RequestVoteResult) {
	panic("Not implemented")
}

func (s *handlers) OnLogAppendRequest(host RaftHost, fromPeerID int, req *AppendEntryRpc) {
	panic("Not implemented")
}

func (s *handlers) OnLogAppendResponse(host RaftHost, fromPeerID int, res *AppendEntryResult) {
	panic("Not implemented")
}

func (s *handlers) OnClientCommand(host RaftHost, cmd Command) {
	panic("Not implemented")
}

func (s *handlers) OnClientCommandRPC(host RaftHost, fromPeerID int, req *ClientCommandRpc) {
	panic("Not implemented")
}

func (s *handlers) OnClientCommandResultMsg(host RaftHost, fromPeerID int, res *ClientCommandResult) {
	panic("Not implemented")
}
