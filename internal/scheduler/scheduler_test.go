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
		func(string, []string, []string) {},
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
		func(string, []string, []string) {},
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
		func(string, []string, []string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	mu.Lock()
	if len(requested) != 1 {
		t.Errorf("round_robin: requested %d, want 1", len(requested))
	}
	mu.Unlock()
}

func TestAllSucceeded(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "s2", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 2},
	}
	sc := makeConfig("broadcast", servers)
	var allOK bool
	s := New(sc,
		func(string, serverconfig.Server) {},
		func(string) { allOK = true },
		func(string, []string, []string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	s.NotifyCompleted("/a.dat", "s1")
	s.NotifyCompleted("/a.dat", "s2")
	if !allOK {
		t.Error("should trigger onAllSucceeded when all servers completed")
	}
}

func TestPartialCompleted(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "s2", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 2},
	}
	sc := makeConfig("broadcast", servers)
	var partial bool
	var succeeded, failed []string
	s := New(sc,
		func(string, serverconfig.Server) {},
		func(string) {},
		func(fp string, ok []string, ko []string) {
			partial = true
			succeeded = ok
			failed = ko
		},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	s.NotifyCompleted("/a.dat", "s1")
	s.NotifyFailed("/a.dat", "s2", "timeout")
	if !partial {
		t.Error("should trigger onPartialDone")
	}
	if len(succeeded) != 1 || succeeded[0] != "s1" {
		t.Errorf("succeeded = %v, want [s1]", succeeded)
	}
	if len(failed) != 1 || failed[0] != "s2" {
		t.Errorf("failed = %v, want [s2]", failed)
	}
}

func TestAllFailed(t *testing.T) {
	servers := []config.ServerEntry{
		{Name: "s1", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "s2", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 2},
	}
	sc := makeConfig("broadcast", servers)
	var allFailed bool
	s := New(sc,
		func(string, serverconfig.Server) {},
		func(string) {},
		func(string, []string, []string) {},
		func(string, string) { allFailed = true },
	)
	s.EnqueueFile("/a.dat")
	s.NotifyFailed("/a.dat", "s1", "timeout")
	s.NotifyFailed("/a.dat", "s2", "timeout")
	if !allFailed {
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
		func(string, []string, []string) {},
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
		func(string, []string, []string) {},
		func(string, string) {},
	)
	s.EnqueueFile("/a.dat")
	s.EnqueueFile("/a.dat")
	if count > 1 {
		t.Errorf("duplicate enqueue triggered %d requests, want <= 1", count)
	}
}
