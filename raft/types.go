package raft

// TimeoutKind selects which timer RaftNode schedules next (election wait vs leader heartbeat).
type TimeoutKind int

const (
	TimeoutElection TimeoutKind = iota
	TimeoutLeaderHeartbeat
)

// LogId is (index, term) of a log entry; index starts at 1.
type LogId struct {
	Index int
	Term  int
}

// StartLogId is the identifier of the last entry of an empty log.
var StartLogId = LogId{Index: 0, Term: 0}

// LogEntry is one raft log entry.
type LogEntry struct {
	ID      LogId
	Command Command
}

// PersistentState is persisted raft state (must survive restart).
type PersistentState struct {
	CurrentTerm int
	VotedFor    *int // nil if none
}

// Command is a client command (opaque to raft except process ID for replies).
type Command struct {
	ProcessID int
	CommandID int
	Key       string
	Value     string
}

// CommandResult is returned to the original process after commit.
type CommandResult struct {
	CommandID int
	Key       string
	OldValue  *string
}

// Messages — use interface + pointer types for RPCs.

type Message interface {
	msg()
	Term() int
}

func (*AppendEntryRpc) msg()      {}
func (*AppendEntryResult) msg()   {}
func (*RequestVoteRpc) msg()      {}
func (*RequestVoteResult) msg()   {}
func (*ClientCommandRpc) msg()    {}
func (*ClientCommandResult) msg() {}

// AppendEntryRpc is AppendEntries RPC (one entry or heartbeat).
type AppendEntryRpc struct {
	T            int // leader term
	PrevLog      LogId
	LeaderCommit int
	Entry        *LogEntry // nil = heartbeat
}

func (m *AppendEntryRpc) Term() int { return m.T }

// AppendEntryResult is reply to AppendEntryRpc. LastIndex nil means failure.
type AppendEntryResult struct {
	T         int
	LastIndex *int
}

func (m *AppendEntryResult) Term() int { return m.T }

// RequestVoteRpc is RequestVote RPC.
type RequestVoteRpc struct {
	T       int
	LastLog LogId
}

func (m *RequestVoteRpc) Term() int { return m.T }

// RequestVoteResult is reply to RequestVoteRpc.
type RequestVoteResult struct {
	T           int
	VoteGranted bool
}

func (m *RequestVoteResult) Term() int { return m.T }

// ClientCommandRpc forwards a client command to the leader.
type ClientCommandRpc struct {
	T       int
	Command Command
}

func (m *ClientCommandRpc) Term() int { return m.T }

// ClientCommandResult delivers executed command result to the originator process.
type ClientCommandResult struct {
	T      int
	Result CommandResult
}

func (m *ClientCommandResult) Term() int { return m.T }
