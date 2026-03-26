package rafttest

import (
	"fmt"

	"replicated-log/raft"
)

// ProcessAction records a side effect of the algorithm for mock-based tests (see MockEnv).
type ProcessAction interface {
	String() string
}

type ActSend struct {
	Dest int
	Msg  raft.Message
}

func (a ActSend) String() string { return fmt.Sprintf("Send(%d, %T)", a.Dest, a.Msg) }

type ActResult struct {
	Result raft.CommandResult
}

func (a ActResult) String() string { return fmt.Sprintf("Result(%+v)", a.Result) }

type ActAppendLog struct {
	Entry raft.LogEntry
}

func (a ActAppendLog) String() string { return fmt.Sprintf("AppendLog(%+v)", a.Entry) }

type ActApply struct {
	Command raft.Command
}

func (a ActApply) String() string { return fmt.Sprintf("Apply(%+v)", a.Command) }

type ActWritePersistent struct {
	State raft.PersistentState
}

func (a ActWritePersistent) String() string { return fmt.Sprintf("Write(%+v)", a.State) }

type ActStartTimeout struct {
	Kind raft.TimeoutKind
}

func (a ActStartTimeout) String() string { return fmt.Sprintf("StartTimeout(%v)", a.Kind) }
