package node

import "replicated-log/raft"

// NotifyStateMachine wraps a state machine and invokes a callback on each Apply (for tests).
type NotifyStateMachine struct {
	Inner   *raft.StateMachine
	OnApply func(cmd raft.Command)
}

func (n *NotifyStateMachine) Apply(cmd raft.Command) raft.CommandResult {
	res := n.Inner.Apply(cmd)
	if n.OnApply != nil {
		n.OnApply(cmd)
	}
	return res
}
