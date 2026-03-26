package node

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nikitakosatka/hive/pkg/hive"
	"github.com/nikitakosatka/hive/pkg/network"
	timemodel "github.com/nikitakosatka/hive/pkg/time"

	"replicated-log/raft"
)

func testNodeIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprint(i + 1)
	}
	return ids
}

func TestDistributedReplicatedLogSerialCommands(t *testing.T) {
	const n = 5
	ids := testNodeIDs(n)
	cfg := hive.NewConfig(
		hive.WithNetwork(network.NewReliableNetwork()),
		hive.WithTime(timemodel.NewTime(timemodel.Asynchronous, &timemodel.ConstantLatency{Latency: 5 * time.Millisecond}, 0)),
	)
	sched := TimerSchedule{
		ElectionMin:    400 * time.Millisecond,
		ElectionMargin: 120 * time.Millisecond,
		Heartbeat:      80 * time.Millisecond,
	}
	sim := hive.NewSimulator(cfg)

	type resultEvt struct {
		fromPID int
		res     raft.CommandResult
	}
	results := make(chan resultEvt, 256)

	sms := make([]*raft.StateMachine, n)

	for i := 0; i < n; i++ {
		pid := i + 1
		sid := fmt.Sprint(pid)
		st := raft.NewStorage()
		sms[i] = raft.NewStateMachine()
		node := NewRaftNode(sid, ids, st, sms[i], sched, func(r raft.CommandResult) {
			results <- resultEvt{fromPID: pid, res: r}
		}, nil)
		if err := sim.AddNode(node); err != nil {
			t.Fatal(err)
		}
	}

	if err := sim.Start(); err != nil {
		t.Fatal(err)
	}
	defer sim.Stop()

	time.Sleep(400 * time.Millisecond)

	expectedSM := raft.NewStateMachine()
	cmdID := 100
	for round := 0; round < 25; round++ {
		pid := (round % n) + 1
		cmdID++
		cmd := raft.Command{ProcessID: pid, CommandID: cmdID, Key: fmt.Sprint(cmdID), Value: "v" + fmt.Sprint(cmdID)}
		_ = expectedSM.Apply(cmd)

		nl, err := sim.GetNode(fmt.Sprint(pid))
		if err != nil {
			t.Fatal(err)
		}
		rn := nl.(*RaftNode)
		rn.SubmitClientCommand(cmd)

		select {
		case ev := <-results:
			if ev.res.CommandID != cmd.CommandID {
				t.Fatalf("command id %d vs %d", ev.res.CommandID, cmd.CommandID)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting result")
		}
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		ok := true
		for i := 0; i < n; i++ {
			if !sms[i].Equals(expectedSM) {
				ok = false
				break
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			for i := 0; i < n; i++ {
				if !sms[i].Equals(expectedSM) {
					t.Fatalf("node %d state diverged from expected", i+1)
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRaftNodeStartStop(t *testing.T) {
	ids := testNodeIDs(3)
	st := raft.NewStorage()
	sm := raft.NewStateMachine()
	rn := NewRaftNode("1", ids, st, sm, DefaultTimerSchedule(), nil, nil)
	ctx := context.Background()
	_ = rn.Start(ctx)
	time.Sleep(20 * time.Millisecond)
	_ = rn.Stop()
}
