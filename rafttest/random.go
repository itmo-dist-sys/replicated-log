package rafttest

import (
	"math/rand"

	"replicated-log/raft"
)

var randomStrings = func() []string {
	r := rand.New(rand.NewSource(1))
	out := make([]string, 10)
	for i := range out {
		n := r.Intn(3) + 1
		var b []byte
		for j := 0; j < n; j++ {
			b = append(b, byte('A'+r.Intn(26)))
		}
		out[i] = string(b)
	}
	return out
}()

func nextString(r *rand.Rand) string {
	return randomStrings[r.Intn(len(randomStrings))]
}

func nextCommandID(r *rand.Rand) int {
	return r.Intn(90) + 10
}

func nextCommand(r *rand.Rand, processID int) raft.Command {
	return raft.Command{
		ProcessID: processID,
		CommandID: nextCommandID(r),
		Key:       nextString(r),
		Value:     nextString(r),
	}
}
func nextLogEntry(r *rand.Rand, index, term int, env *MockEnv) raft.LogEntry {
	pid := r.Intn(env.NProcessesVal) + 1
	return raft.LogEntry{
		ID:      raft.LogId{Index: index, Term: term},
		Command: nextCommand(r, pid),
	}
}
