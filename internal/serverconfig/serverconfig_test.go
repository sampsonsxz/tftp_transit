// tftpclient_go/internal/serverconfig/serverconfig_test.go
package serverconfig

import (
	"testing"

	"tftpclient_go/internal/config"
)

func TestEnabledServers(t *testing.T) {
	entries := []config.ServerEntry{
		{Name: "a", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "b", Address: "10.0.0.2", Port: 69, Enabled: false, Priority: 2},
		{Name: "c", Address: "10.0.0.3", Port: 69, Enabled: true, Priority: 3},
	}
	c := New(entries, "broadcast")
	servers := c.EnabledServers()
	if len(servers) != 2 {
		t.Fatalf("EnabledServers count = %d, want 2", len(servers))
	}
	if servers[0].Name != "a" || servers[1].Name != "c" {
		t.Errorf("EnabledServers = [%s, %s], want [a, c]", servers[0].Name, servers[1].Name)
	}
}

func TestPrioritySort(t *testing.T) {
	entries := []config.ServerEntry{
		{Name: "low", Address: "10.0.0.3", Port: 69, Enabled: true, Priority: 10},
		{Name: "high", Address: "10.0.0.1", Port: 69, Enabled: true, Priority: 1},
		{Name: "mid", Address: "10.0.0.2", Port: 69, Enabled: true, Priority: 5},
	}
	c := New(entries, "broadcast")
	servers := c.EnabledServers()
	if servers[0].Name != "high" {
		t.Errorf("first server = %s, want high", servers[0].Name)
	}
	if servers[1].Name != "mid" {
		t.Errorf("second server = %s, want mid", servers[1].Name)
	}
	if servers[2].Name != "low" {
		t.Errorf("third server = %s, want low", servers[2].Name)
	}
}

func TestParsePolicy(t *testing.T) {
	tests := []struct {
		input string
		want  SchedulePolicy
	}{
		{"broadcast", PolicyBroadcast},
		{"priority_first", PolicyPriorityFirst},
		{"round_robin", PolicyRoundRobin},
		{"unknown", PolicyBroadcast},
	}
	for _, tt := range tests {
		got := ParsePolicy(tt.input)
		if got != tt.want {
			t.Errorf("ParsePolicy(%q) = %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestEmptyServers(t *testing.T) {
	c := New(nil, "broadcast")
	if len(c.EnabledServers()) != 0 {
		t.Error("EnabledServers should be empty for nil entries")
	}
}
