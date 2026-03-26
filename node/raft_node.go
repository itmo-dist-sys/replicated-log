package node

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/nikitakosatka/hive/pkg/hive"

	"replicated-log/raft"
)

// TimerSchedule drives election vs heartbeat waits (larger ElectionMin reduces spurious elections under Hive latency).
type TimerSchedule struct {
	ElectionMin    time.Duration
	ElectionMargin time.Duration
	Heartbeat      time.Duration
}

func DefaultTimerSchedule() TimerSchedule {
	return TimerSchedule{
		ElectionMin:    80 * time.Millisecond,
		ElectionMargin: 15 * time.Millisecond,
		Heartbeat:      50 * time.Millisecond,
	}
}

func (ts TimerSchedule) electionTimeoutFor(pid int) time.Duration {
	return ts.ElectionMin + time.Duration(pid-1)*ts.ElectionMargin
}

// RaftNode wires the simulator to raft.RaftHandlers.
type RaftNode struct {
	*hive.BaseNode
	host     *raftNodeHost
	handlers raft.RaftHandlers

	mu           sync.Mutex
	bootstrapped bool
}

func NewRaftNode(selfID string, all []string, storage raft.StorageOps, machine raft.StateMachineOps, sched TimerSchedule, onResult func(raft.CommandResult), handlers raft.RaftHandlers) *RaftNode {
	if handlers == nil {
		handlers = raft.NewRaftHandlers()
	}
	base := hive.NewBaseNode(selfID)
	host := newRaftNodeHost(selfID, all, storage, machine, sched, onResult)
	rn := &RaftNode{
		BaseNode: base,
		host:     host,
		handlers: handlers,
	}
	host.bindNode(rn)
	return rn
}

// SetSendFunc wires the simulator network into the raft host.
func (rn *RaftNode) SetSendFunc(fn func(string, *hive.Message) error) {
	rn.BaseNode.SetSendFunc(fn)
	rn.host.SetSend(fn)
}

func (rn *RaftNode) bootstrapIfNeeded() {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.bootstrapped {
		return
	}
	rn.handlers.Bootstrap(rn.host)
	rn.bootstrapped = true
}

// Receive implements incoming RPC / client relay messages.
func (rn *RaftNode) Receive(msg *hive.Message) error {
	src, err := strconv.Atoi(msg.From)
	if err != nil {
		return err
	}
	switch m := msg.Payload.(type) {
	case *raft.RequestVoteRpc:
		rn.handlers.OnVoteRequest(rn.host, src, m)
	case *raft.RequestVoteResult:
		rn.handlers.OnVoteResponse(rn.host, src, m)
	case *raft.AppendEntryRpc:
		rn.handlers.OnLogAppendRequest(rn.host, src, m)
	case *raft.AppendEntryResult:
		rn.handlers.OnLogAppendResponse(rn.host, src, m)
	case *raft.ClientCommandRpc:
		rn.handlers.OnClientCommandRPC(rn.host, src, m)
	case *raft.ClientCommandResult:
		rn.handlers.OnClientCommandResultMsg(rn.host, src, m)
	}
	return nil
}

// SubmitClientCommand submits a local client command (e.g. test or CLI).
func (rn *RaftNode) SubmitClientCommand(cmd raft.Command) {
	rn.handlers.OnClientCommand(rn.host, cmd)
}

// Stop stops timers and the base node.
func (rn *RaftNode) Stop() error {
	rn.host.StopTimers()
	err := rn.BaseNode.Stop()
	rn.mu.Lock()
	rn.bootstrapped = false
	rn.mu.Unlock()
	return err
}

// Start starts message processing and performs a one-time raft.RaftHandlers.Bootstrap with Send already configured.
func (rn *RaftNode) Start(ctx context.Context) error {
	if err := rn.BaseNode.Start(ctx); err != nil {
		return err
	}
	rn.bootstrapIfNeeded()
	return nil
}

// Host exposes the raft.RaftHost for tests or advanced wiring.
func (rn *RaftNode) Host() raft.RaftHost { return rn.host }
