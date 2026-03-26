package node

import (
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/nikitakosatka/hive/pkg/hive"

	"replicated-log/raft"
)

// raftNodeHost implements raft.RaftHost for a simulator node.
type raftNodeHost struct {
	nodeID   int
	selfID   string
	allIDs   []string
	sendFn   func(to string, msg *hive.Message) error
	storage  raft.StorageOps
	machine  raft.StateMachineOps
	onResult func(raft.CommandResult)
	schedule TimerSchedule

	timer   *time.Timer
	timerMu sync.Mutex
	// timeoutSeq invalidates stale time.AfterFunc callbacks after reschedule/StopTimers.
	timeoutSeq uint64

	node *RaftNode
}

func newRaftNodeHost(selfID string, all []string, storage raft.StorageOps, machine raft.StateMachineOps, sched TimerSchedule, onResult func(raft.CommandResult)) *raftNodeHost {
	pid, _ := strconv.Atoi(selfID)
	return &raftNodeHost{
		nodeID:   pid,
		selfID:   selfID,
		allIDs:   all,
		storage:  storage,
		machine:  machine,
		schedule: sched,
		onResult: onResult,
	}
}

func (h *raftNodeHost) bindNode(n *RaftNode) { h.node = n }

func (h *raftNodeHost) SetSend(fn func(string, *hive.Message) error) { h.sendFn = fn }

func (h *raftNodeHost) ProcessID() int           { return h.nodeID }
func (h *raftNodeHost) NProcesses() int          { return len(h.allIDs) }
func (h *raftNodeHost) Storage() raft.StorageOps { return h.storage }
func (h *raftNodeHost) Machine() raft.StateMachineOps {
	return h.machine
}

func (h *raftNodeHost) Send(destID int, msg raft.Message) {
	to := fmt.Sprint(destID)
	_ = h.sendFn(to, hive.NewMessage(h.selfID, to, msg))
}

func (h *raftNodeHost) OnClientCommandResult(result raft.CommandResult) {
	if h.onResult != nil {
		h.onResult(result)
	}
}

func (h *raftNodeHost) StartTimeout(kind raft.TimeoutKind) {
	h.timerMu.Lock()
	defer h.timerMu.Unlock()
	if h.timer != nil {
		h.timer.Stop()
	}
	h.timeoutSeq++
	seq := h.timeoutSeq
	scheduledKind := kind
	var d time.Duration
	switch kind {
	case raft.TimeoutLeaderHeartbeat:
		d = h.schedule.Heartbeat
	default:
		d = h.schedule.electionTimeoutFor(h.nodeID)
	}
	h.timer = time.AfterFunc(d, func() {
		if h.node == nil || !h.node.IsRunning() {
			return
		}
		h.timerMu.Lock()
		alive := seq == h.timeoutSeq
		h.timerMu.Unlock()
		if !alive {
			return
		}
		switch scheduledKind {
		case raft.TimeoutLeaderHeartbeat:
			h.node.handlers.OnLeaderHeartbeatTimeout(h)
		default:
			h.node.handlers.OnElectionTimeout(h)
		}
	})
}

func (h *raftNodeHost) StopTimers() {
	h.timerMu.Lock()
	defer h.timerMu.Unlock()
	h.timeoutSeq++
	if h.timer != nil {
		h.timer.Stop()
		h.timer = nil
	}
}
