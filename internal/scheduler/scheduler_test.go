// tftpclient_go/internal/scheduler/scheduler_test.go
package scheduler

import (
	"sync"
	"testing"

	"tftpclient_go/internal/config"
	"tftpclient_go/internal/serverconfig"
)

func makeConfig(policy string, servers []config.ServerEntry) *serverconfig.Config {
	return serverconfig.New(servers, policy)
}

func TestEnqueueBroadcast(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "s2", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 2},
	}
	sc := makeConfig("broadcast", servers)
	var mu sync.Mutex
	var requested []string
	s := New(sc,
		func(fp string, sv serverconfig.Server) {
			mu.Lock()
			requested = append(requested, sv.Name)
			mu.Unlock()
		},
		func(string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	mu.Lock()
	if len(requested) != 2 {
		t.Errorf("broadcast: requested %d servers, want 2", len(requested))
	}
	mu.Unlock()
}

func TestEnqueuePriorityFirst(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "high", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "low", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 10},
	}
	sc := makeConfig("priority_first", servers)
	var mu sync.Mutex
	var requested []string
	s := New(sc,
		func(fp string, sv serverconfig.Server) {
			mu.Lock()
			requested = append(requested, sv.Name)
			mu.Unlock()
		},
		func(string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	mu.Lock()
	if len(requested) != 1 || requested[0] != "high" {
		t.Errorf("priority_first: requested %v, want [high]", requested)
	}
	mu.Unlock()
}

func TestEnqueueRoundRobin(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "s2", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 2},
	}
	sc := makeConfig("round_robin", servers)
	var mu sync.Mutex
	var requested []string
	s := New(sc,
		func(fp string, sv serverconfig.Server) {
			mu.Lock()
			requested = append(requested, sv.Name)
			mu.Unlock()
		},
		func(string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	mu.Lock()
	if len(requested) != 1 {
		t.Errorf("round_robin: requested %d, want 1", len(requested))
	}
	mu.Unlock()
}

func TestNotifyCompleted(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
	}
	sc := makeConfig("broadcast", servers)
	var completed bool
	s := New(sc,
		func(string, serverconfig.Server) {},
		func(string) { completed = true },
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	s.NotifyCompleted("/a.dat", "s1")
	if !completed {
		t.Error("should trigger onAllCompleted when all servers done")
	}
}

func TestNotifyFailed(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
	}
	sc := makeConfig("broadcast", servers)
	var failed bool
	s := New(sc,
		func(string, serverconfig.Server) {},
		func(string) {},
		func(string, string) { failed = true },
	)
	s.EnqueueFile("/a.dat")
	s.NotifyFailed("/a.dat", "s1", "timeout")
	if !failed {
		t.Error("should trigger onAllFailed when all servers failed")
	}
}

func TestCancelFile(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
	}
	sc := makeConfig("broadcast", servers)
	s := New(sc,
		func(string, serverconfig.Server) {},
		func(string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	s.Cancel("/a.dat")
	if s.PendingCount() != 0 {
		t.Errorf("PendingCount after cancel = %d, want 0", s.PendingCount())
	}
}

func TestDuplicateEnqueue(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
	}
	sc := makeConfig("broadcast", servers)
	var count int
	s := New(sc,
		func(string, serverconfig.Server) { count++ },
		func(string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	s.EnqueueFile("/a.dat")
	if count > 1 {
		t.Errorf("duplicate enqueue triggered %d requests, want <= 1", count)
	}
}
