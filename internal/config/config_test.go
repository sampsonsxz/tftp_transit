// tftpclient_go/internal/config/config_test.go
package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadValidConfig(t *testing.T) {
	content := `
local_port: 6669
scan_interval: 5s
comtrade_path: /int/
is_backup: true
backup_path: /backup/
log_path: /var/log/

max_receive_sessions: 10
max_send_sessions: 5

log:
  console_level: debug
  file_level: trace
  max_size_mb: 10
  max_backups: 5

servers:
  - name: primary
    address: 192.168.1.100
    port: 69
    enabled: true
    priority: 1
  - name: backup
    address: 192.168.1.101
    port: 69
    enabled: false
    priority: 2

schedule_policy: priority_first

tftp:
  timeout: 3s
  max_retries: 10
  block_size: 1024
`
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	if cfg.LocalPort != 6669 {
		t.Errorf("LocalPort = %d, want 6669", cfg.LocalPort)
	}
	if cfg.ScanInterval != 5*time.Second {
		t.Errorf("ScanInterval = %v, want 5s", cfg.ScanInterval)
	}
	if cfg.ComtradePath != "/int/" {
		t.Errorf("ComtradePath = %q, want /int/", cfg.ComtradePath)
	}
	if !cfg.IsBackup {
		t.Error("IsBackup should be true")
	}
	if cfg.MaxReceiveSessions != 10 {
		t.Errorf("MaxReceiveSessions = %d, want 10", cfg.MaxReceiveSessions)
	}
	if cfg.Log.ConsoleLevel != "debug" {
		t.Errorf("Log.ConsoleLevel = %q, want debug", cfg.Log.ConsoleLevel)
	}
	if len(cfg.Servers) != 2 {
		t.Errorf("Servers count = %d, want 2", len(cfg.Servers))
	}
	if cfg.SchedulePolicy != "priority_first" {
		t.Errorf("SchedulePolicy = %q, want priority_first", cfg.SchedulePolicy)
	}
	if cfg.TFTP.Timeout != 3*time.Second {
		t.Errorf("TFTP.Timeout = %v, want 3s", cfg.TFTP.Timeout)
	}
	if cfg.TFTP.BlockSize != 1024 {
		t.Errorf("TFTP.BlockSize = %d, want 1024", cfg.TFTP.BlockSize)
	}
}

func TestLoadDefaults(t *testing.T) {
	content := `
servers:
  - name: default
    address: 10.0.0.1
    port: 69
    enabled: true
    priority: 0
`
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	if cfg.LocalPort != 6669 {
		t.Errorf("default LocalPort = %d, want 6669", cfg.LocalPort)
	}
	if cfg.ScanInterval != 5*time.Second {
		t.Errorf("default ScanInterval = %v, want 5s", cfg.ScanInterval)
	}
	if cfg.MaxReceiveSessions != 10 {
		t.Errorf("default MaxReceiveSessions = %d, want 10", cfg.MaxReceiveSessions)
	}
	if cfg.MaxSendSessions != 5 {
		t.Errorf("default MaxSendSessions = %d, want 5", cfg.MaxSendSessions)
	}
	if cfg.TFTP.Timeout != 2*time.Second {
		t.Errorf("default TFTP.Timeout = %v, want 2s", cfg.TFTP.Timeout)
	}
	if cfg.TFTP.MaxRetries != 5 {
		t.Errorf("default TFTP.MaxRetries = %d, want 5", cfg.TFTP.MaxRetries)
	}
	if cfg.TFTP.BlockSize != 512 {
		t.Errorf("default TFTP.BlockSize = %d, want 512", cfg.TFTP.BlockSize)
	}
	if cfg.Log.MaxSizeMB != 5 {
		t.Errorf("default Log.MaxSizeMB = %d, want 5", cfg.Log.MaxSizeMB)
	}
	if cfg.Log.MaxBackups != 3 {
		t.Errorf("default Log.MaxBackups = %d, want 3", cfg.Log.MaxBackups)
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load("/nonexistent/config.yaml")
	if err == nil {
		t.Error("Load() should return error for missing file")
	}
}

func TestLoadInvalidYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(path, []byte("{{invalid yaml"), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := Load(path)
	if err == nil {
		t.Error("Load() should return error for invalid YAML")
	}
}

func TestParseSchedulePolicy(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"broadcast", "broadcast"},
		{"priority_first", "priority_first"},
		{"round_robin", "round_robin"},
		{"unknown", "broadcast"},
	}
	for _, tt := range tests {
		got := ParseSchedulePolicy(tt.input)
		if got != tt.want {
			t.Errorf("ParseSchedulePolicy(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}
