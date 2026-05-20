// tftpclient_go/internal/serverconfig/serverconfig.go
package serverconfig

import (
	"sort"

	"tftpclient_go/internal/config"
)

type SchedulePolicy int

const (
	PolicyBroadcast SchedulePolicy = iota
	PolicyPriorityFirst
	PolicyRoundRobin
)

type Server struct {
	Name     string
	Address  string
	Port     uint16
	Enabled  bool
	Priority int
}

type Config struct {
	servers []Server
	policy  SchedulePolicy
}

func New(entries []config.ServerEntry, policy string) *Config {
	servers := make([]Server, 0, len(entries))
	for _, e := range entries {
		servers = append(servers, Server{
			Name:     e.Name,
			Address:  e.Address,
			Port:     e.Port,
			Enabled:  e.Enabled,
			Priority: e.Priority,
		})
	}
	return &Config{
		servers: servers,
		policy:  ParsePolicy(policy),
	}
}

func (c *Config) EnabledServers() []Server {
	result := make([]Server, 0)
	for _, s := range c.servers {
		if s.Enabled {
			result = append(result, s)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Priority < result[j].Priority
	})
	return result
}

func (c *Config) Policy() SchedulePolicy {
	return c.policy
}

func ParsePolicy(s string) SchedulePolicy {
	switch s {
	case "priority_first":
		return PolicyPriorityFirst
	case "round_robin":
		return PolicyRoundRobin
	default:
		return PolicyBroadcast
	}
}
